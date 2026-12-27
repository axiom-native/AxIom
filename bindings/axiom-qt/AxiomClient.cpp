#include "AxiomClient.h"

#include <QJsonArray>
#include <QJsonDocument>
#include <QMetaObject>
#include <QPointer>
#include <QSemaphore>
#include <QThread>

#include <atomic>
#include <exception>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>

static QJsonObject permissionDeniedOutput(const QString& message) {
    QJsonObject error;
    error.insert(QStringLiteral("code"), QStringLiteral("permission_denied"));
    error.insert(QStringLiteral("message"), message);
    QJsonObject output;
    output.insert(QStringLiteral("is_error"), true);
    output.insert(QStringLiteral("error"), error);
    return output;
}

static QJsonObject denyResponse(const QString& message) {
    QJsonObject result;
    result.insert(QStringLiteral("output"), permissionDeniedOutput(message));
    QJsonObject response;
    response.insert(QStringLiteral("result"), result);
    return response;
}

static QJsonObject invokeHandlerOutput(const std::function<QJsonValue(const QJsonObject&)>& handler,
                                       const QJsonObject& args) {
    QJsonObject output;
    try {
        const QJsonValue result = handler(args);
        output.insert(QStringLiteral("is_error"), false);
        output.insert(QStringLiteral("result"), result);
    } catch (const std::exception&) {
        QJsonObject error;
        error.insert(QStringLiteral("code"), QStringLiteral("internal"));
        error.insert(QStringLiteral("message"), QStringLiteral("tool handler failed"));
        output.insert(QStringLiteral("is_error"), true);
        output.insert(QStringLiteral("error"), error);
    } catch (...) {
        QJsonObject error;
        error.insert(QStringLiteral("code"), QStringLiteral("internal"));
        error.insert(QStringLiteral("message"), QStringLiteral("tool handler failed"));
        output.insert(QStringLiteral("is_error"), true);
        output.insert(QStringLiteral("error"), error);
    }
    return output;
}

class StreamWorker : public QThread {
public:
    StreamWorker(QPointer<AxiomClient> client, quint64 session_id,
                 std::shared_ptr<axiom::EventStream> stream)
        : client_(client), session_id_(session_id), stream_(std::move(stream)) {}

    ~StreamWorker() override {
        if (stream_) {
            stream_->close();
            stream_.reset();
        }
    }

    void ack() { ack_.release(1); }

protected:
    void run() override {
        while (!isInterruptionRequested()) {
            if (!stream_) break;
            auto result = stream_->poll(250);
            if (result.code == AXIOM_POLL_TIMEOUT) {
                continue;
            }
            if (!result.is_ok()) {
                break;
            }
            const std::string& raw = *result;
            const QString batch = QString::fromUtf8(raw.data(), static_cast<int>(raw.size()));
            AxiomClient* client = client_.data();
            if (!client) break;
            QMetaObject::invokeMethod(
                client,
                [client, sid = session_id_, batch, self = this]() {
                    client->onBatch(sid, batch, self);
                },
                Qt::QueuedConnection);
            // At most one unconsumed forwarded batch per stream; wait for the GUI ack.
            while (!isInterruptionRequested()) {
                if (ack_.tryAcquire(1, 50)) {
                    break;
                }
            }
        }
        if (stream_) {
            stream_->close();
            stream_.reset();
        }
    }

private:
    QPointer<AxiomClient> client_;
    quint64 session_id_;
    std::shared_ptr<axiom::EventStream> stream_;
    QSemaphore ack_{0};
};


// ---------------------------------------------------------------------------
// Shared teardown state
//
// Stream workers, handler tasks, the runtime handle, the approval-hook ID, and the
// shutdown flag live here rather than as QObject members so this state can outlive
// the QObject. The destructor must be able to return while a user handler is still
// blocked waiting for the destroying thread (a BlockingQueuedConnection round-trip
// into the GUI thread is the canonical case: it is released only by ~QObject, which
// runs *after* member destructors). In-object joins are therefore impossible in that
// state; instead both `shutdown()` and the destructor hand every join to a detached
// teardown thread that claims the work exactly once. Handler tasks likewise touch
// only this state, never client members.
//
// Lifetime: the teardown thread and every handler task hold a shared_ptr (via
// enable_shared_from_this), so the state is destroyed only after the last holder
// is really done — never while the teardown thread is running.
// ---------------------------------------------------------------------------
class AxiomClientSharedState : public std::enable_shared_from_this<AxiomClientSharedState> {
public:
    explicit AxiomClientSharedState(std::unique_ptr<axiom::Runtime> runtime)
        : runtime_(std::move(runtime)) {}

    bool shutting_down() const { return shutting_down_.load(std::memory_order_acquire); }
    void mark_shutting_down() { shutting_down_.store(true, std::memory_order_release); }

    void set_approval_hook(uint64_t hook_id) {
        std::lock_guard<std::mutex> lock(runtime_mutex_);
        approval_hook_id_ = hook_id;
    }

    // All runtime access funnels through this so the teardown thread can drop the
    // runtime after the joins, while late callers observe an empty runtime instead
    // of a dangling pointer. `f` must not re-enter the client.
    template <typename F>
    auto with_runtime(F&& f) const -> decltype(f(std::declval<axiom::Runtime*>())) {
        std::lock_guard<std::mutex> lock(runtime_mutex_);
        return f(runtime_ ? runtime_.get() : nullptr);
    }

    // Snapshot of every worker for interruption; shared ownership keeps them alive
    // until the teardown thread has joined them.
    std::vector<std::shared_ptr<StreamWorker>> teardown_workers() {
        std::lock_guard<std::mutex> lock(workers_mutex_);
        return workers_;
    }

    // One-shot claim of the teardown work; the claimer spawns the detached thread.
    // The claim CAS happens before the thread touches the task list, so a task
    // started after the claim either joins before the move or runs inline (see
    // start_task) — never a dangling std::thread at destruction.
    bool request_teardown(bool emit_closed, QPointer<AxiomClient> client) {
        bool expected = false;
        if (!teardown_claimed_.compare_exchange_strong(expected, true,
                                                       std::memory_order_acq_rel)) {
            return false;
        }
        auto self = shared_from_this();
        std::vector<std::shared_ptr<StreamWorker>> workers = teardown_workers();
        std::thread([self, emit_closed, client, workers = std::move(workers)]() {
            for (const auto& worker : workers) {
                if (worker) worker->wait();
            }
            std::vector<std::thread> tasks;
            {
                std::lock_guard<std::mutex> lock(self->tasks_mutex_);
                tasks = std::move(self->tasks_);
                self->tasks_.clear();
            }
            for (std::thread& task : tasks) {
                if (task.joinable()) task.join();
            }
            // Every task that could still touch the runtime has been joined.
            {
                std::lock_guard<std::mutex> lock(self->runtime_mutex_);
                if (self->runtime_ && self->approval_hook_id_) {
                    (void)self->runtime_->hook_unregister(*self->approval_hook_id_);
                    self->approval_hook_id_.reset();
                }
                self->runtime_.reset();
            }
            if (emit_closed) {
                // QPointer nulls once ~QObject ran; the destructor disconnects first,
                // so even the tiny pre-~QObject window reaches no receivers.
                if (AxiomClient* c = client.data()) emit c->closed();
            }
        }).detach();
        return true;
    }

    void add_worker(std::shared_ptr<StreamWorker> worker) {
        std::lock_guard<std::mutex> lock(workers_mutex_);
        workers_.push_back(std::move(worker));
    }

    // Handler tasks are plain threads tracked here; each holds a shared_ptr to this
    // state, so the task list can never dangle. Tasks racing the teardown claim run
    // inline instead: their first statement observes shutting_down and returns, so
    // no host callback runs after teardown began.
    void start_task(std::function<void()> body) {
        std::unique_lock<std::mutex> lock(tasks_mutex_);
        if (teardown_claimed_.load(std::memory_order_acquire)) {
            lock.unlock();
            body();  // Observes shutting_down; skips host work.
            return;
        }
        tasks_.emplace_back([self = shared_from_this(), body = std::move(body)]() { body(); });
    }

private:
    friend class AxiomClient;

    mutable std::mutex runtime_mutex_;
    std::unique_ptr<axiom::Runtime> runtime_;
    std::optional<uint64_t> approval_hook_id_;

    mutable std::mutex workers_mutex_;
    std::vector<std::shared_ptr<StreamWorker>> workers_;

    mutable std::mutex tasks_mutex_;
    std::vector<std::thread> tasks_;

    std::atomic<bool> shutting_down_{false};
    std::atomic<bool> teardown_claimed_{false};
};

AxiomClient::AxiomClient(std::unique_ptr<axiom::Runtime> runtime, QObject* parent)
    : QObject(parent) {
    shared_ = std::make_shared<AxiomClientSharedState>(std::move(runtime));
    auto hook = shared_->with_runtime([](axiom::Runtime* rt) -> axiom::Result<uint64_t> {
        if (!rt) {
            return axiom::Result<uint64_t>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        }
        return rt->hook_register(
            "{\"kind\":\"on_tool_call\",\"approval_policy\":{\"auto_allow\":[\"read\"]}}");
    });
    if (hook.is_ok()) {
        shared_->set_approval_hook(*hook);
    }
}

AxiomClient::~AxiomClient() {
    // Destruction contract (docs/embedding.md): flag teardown, request worker
    // interruption, deny approvals, then hand all joins to the detached teardown
    // thread. The destructor itself performs no join, so it returns even while a
    // user handler is still parked waiting for this thread.
    shared_->mark_shutting_down();
    denyAllApprovals();
    const auto workers = shared_->teardown_workers();
    for (const auto& worker : workers) {
        if (worker) {
            worker->requestInterruption();
            worker->ack();
        }
    }
    shared_->request_teardown(false, QPointer<AxiomClient>(this));
}

axiom::Result<void> AxiomClient::registerProviderBridge(const std::string& bridge_config_json) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->provider_register_bridge(bridge_config_json);
    });
}

axiom::Result<void> AxiomClient::registerHostTool(const std::string& tool_spec_json) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->tool_register(tool_spec_json);
    });
}

axiom::Result<void> AxiomClient::registerAction(const std::string& tool_spec_json,
                                                ActionRisk risk,
                                                const QString& title,
                                                std::function<QJsonValue(const QJsonObject&)> handler) {
    const QJsonDocument doc = QJsonDocument::fromJson(QByteArray::fromStdString(tool_spec_json));
    if (!doc.isObject()) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT,
                                         "tool spec must be a JSON object");
    }
    const QJsonObject spec = doc.object();
    const QJsonValue name_value = spec.value(QStringLiteral("name"));
    if (!name_value.isString() || name_value.toString().trimmed().isEmpty()) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT,
                                         "tool spec name must be a non-empty string");
    }
    if (!handler) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT, "action handler is required");
    }
    const QString risk_text = risk == ActionRisk::Read
                                  ? QStringLiteral("read")
                                  : (risk == ActionRisk::Destructive ? QStringLiteral("destructive")
                                                                     : QStringLiteral("write"));
    QJsonObject action;
    action.insert(QStringLiteral("tool"), spec);
    action.insert(QStringLiteral("title"), title);
    action.insert(QStringLiteral("risk"), risk_text);
    const std::string action_json =
        QJsonDocument(action).toJson(QJsonDocument::Compact).toStdString();
    const auto registered = shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->action_register(action_json);
    });
    if (!registered.is_ok()) return registered;
    const QString name = name_value.toString();
    std::lock_guard<std::mutex> lock(handlers_mutex_);
    actions_[name] = std::move(handler);
    return axiom::Result<void>::ok();
}

axiom::Result<quint64> AxiomClient::registerHook(const QString& config_json) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<quint64> {
        if (!rt) return axiom::Result<quint64>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        auto result = rt->hook_register(config_json.toStdString());
        if (!result.is_ok()) {
            return axiom::Result<quint64>::fail(result.code, result.error);
        }
        return axiom::Result<quint64>::ok(static_cast<quint64>(*result));
    });
}

axiom::Result<void> AxiomClient::unregisterHook(quint64 hook_id) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->hook_unregister(static_cast<uint64_t>(hook_id));
    });
}

axiom::Result<void> AxiomClient::respondHook(quint64 request_id, const QJsonObject& response) {
    {
        std::lock_guard<std::mutex> lock(approvals_mutex_);
        pending_approvals_.erase(request_id);
    }
    const std::string json =
        QJsonDocument(response).toJson(QJsonDocument::Compact).toStdString();
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->hook_respond(static_cast<uint64_t>(request_id), json);
    });
}

axiom::Result<void> AxiomClient::setLogCallback(axiom_log_callback_t callback) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->set_log_callback(callback);
    });
}

void AxiomClient::setInteractiveApproval(bool enabled) {
    std::lock_guard<std::mutex> lock(approvals_mutex_);
    interactive_approval_ = enabled;
}

void AxiomClient::resolveApproval(quint64 invocation_id, bool allow) {
    resolvePendingApproval(invocation_id, allow);
}

void AxiomClient::resolvePendingApproval(quint64 invocation_id, bool allow) {
    quint64 request_id = 0;
    {
        std::lock_guard<std::mutex> lock(approvals_mutex_);
        for (const auto& kv : pending_approvals_) {
            if (kv.second.invocation_id == invocation_id) {
                request_id = kv.first;
                break;
            }
        }
    }
    if (request_id == 0) return;
    QJsonObject response;
    if (allow) {
        response.insert(QStringLiteral("result"), QJsonObject{});
    } else {
        response = denyResponse(QStringLiteral("denied by user"));
    }
    (void)respondHook(request_id, response);
}

void AxiomClient::denyApprovalsForSession(quint64 session_id, std::optional<quint64> turn_id) {
    std::vector<quint64> targets;
    {
        std::lock_guard<std::mutex> lock(approvals_mutex_);
        for (auto it = pending_approvals_.begin(); it != pending_approvals_.end();) {
            const auto& pending = it->second;
            const bool matches_session = pending.session_id == session_id;
            const bool matches_turn = !turn_id.has_value() || pending.turn_id == *turn_id;
            if (matches_session && matches_turn) {
                targets.push_back(it->first);
                it = pending_approvals_.erase(it);
            } else {
                ++it;
            }
        }
    }
    const QJsonObject response = denyResponse(QStringLiteral("denied by user"));
    for (quint64 request_id : targets) {
        (void)shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
            if (!rt) return axiom::Result<void>::ok();
            const std::string json =
                QJsonDocument(response).toJson(QJsonDocument::Compact).toStdString();
            return rt->hook_respond(static_cast<uint64_t>(request_id), json);
        });
    }
}

void AxiomClient::denyAllApprovals() {
    std::vector<quint64> targets;
    {
        std::lock_guard<std::mutex> lock(approvals_mutex_);
        for (const auto& kv : pending_approvals_) targets.push_back(kv.first);
        pending_approvals_.clear();
    }
    const QJsonObject response = denyResponse(QStringLiteral("denied by user"));
    for (quint64 request_id : targets) {
        (void)shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
            if (!rt) return axiom::Result<void>::ok();
            const std::string json =
                QJsonDocument(response).toJson(QJsonDocument::Compact).toStdString();
            return rt->hook_respond(static_cast<uint64_t>(request_id), json);
        });
    }
}

axiom::Result<void> AxiomClient::setContext(quint64 session_id, const QString& text) {
    if (text.isEmpty()) {
        return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
            if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
            auto session = rt->session(static_cast<uint64_t>(session_id));
            if (!session.is_ok()) {
                return axiom::Result<void>::fail(session.code, session.error);
            }
            return session->clear_context();
        });
    }
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        auto session = rt->session(static_cast<uint64_t>(session_id));
        if (!session.is_ok()) {
            return axiom::Result<void>::fail(session.code, session.error);
        }
        return session->set_context(text.toStdString());
    });
}

axiom::Result<void> AxiomClient::createSession(const std::string& session_config_json,
                                                quint64* out_session_id) {
    if (!out_session_id) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT, "out_session_id is null");
    }
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        auto result = rt->session_create(session_config_json);
        if (!result.is_ok()) {
            return axiom::Result<void>::fail(result.code, result.error);
        }
        *out_session_id = static_cast<quint64>(*result);
        return axiom::Result<void>::ok();
    });
}

axiom::Result<void> AxiomClient::deleteSession(quint64 session_id) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->session_delete(static_cast<uint64_t>(session_id));
    });
}

axiom::Result<quint64> AxiomClient::submit(quint64 session_id, const std::string& input_json) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<quint64> {
        if (!rt) return axiom::Result<quint64>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        auto result = rt->session_submit(static_cast<uint64_t>(session_id), input_json);
        if (!result.is_ok()) {
            return axiom::Result<quint64>::fail(result.code, result.error);
        }
        return axiom::Result<quint64>::ok(static_cast<quint64>(*result));
    });
}

axiom::Result<void> AxiomClient::submit(quint64 session_id, const std::string& input_json,
                                        quint64* out_turn_id) {
    if (!out_turn_id) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT, "out_turn_id is null");
    }
    auto result = submit(session_id, input_json);
    if (!result.is_ok()) {
        return axiom::Result<void>::fail(result.code, result.error);
    }
    *out_turn_id = *result;
    return axiom::Result<void>::ok();
}

axiom::Result<void> AxiomClient::cancel(quint64 session_id, quint64 turn_id) {
    auto result = shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->session_cancel(static_cast<uint64_t>(session_id),
                                  static_cast<uint64_t>(turn_id));
    });
    if (result.is_ok()) {
        denyApprovalsForSession(session_id, static_cast<quint64>(turn_id));
    }
    return result;
}

axiom::Result<quint64> AxiomClient::restoreSession(const std::string& restore_json) const {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<quint64> {
        if (!rt) return axiom::Result<quint64>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        auto result = rt->session_restore(restore_json);
        if (!result.is_ok()) {
            return axiom::Result<quint64>::fail(result.code, result.error);
        }
        return axiom::Result<quint64>::ok(static_cast<quint64>(*result));
    });
}

axiom::Result<std::string> AxiomClient::listSessionsInfo() const {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<std::string> {
        if (!rt) return axiom::Result<std::string>::fail(AXIOM_ERROR_INVALID_STATE,
                                                         "runtime released");
        return rt->session_list_info();
    });
}

bool AxiomClient::toolProgress(quint64 invocation_id, const QString& delta) const {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> bool {
        if (!rt) return false;
        return rt->tool_progress(static_cast<uint64_t>(invocation_id), delta.toStdString()).is_ok();
    });
}

axiom::Result<void> AxiomClient::cancelInvocation(quint64 session_id,
                                                   quint64 invocation_id) const {
    auto result = shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
        if (!rt) return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_STATE, "runtime released");
        return rt->session_cancel_invocation(static_cast<uint64_t>(session_id),
                                             static_cast<uint64_t>(invocation_id));
    });
    // Deny any pending local approval tied to this invocation so it is not left waiting.
    std::vector<quint64> targets;
    {
        std::lock_guard<std::mutex> lock(approvals_mutex_);
        for (auto it = pending_approvals_.begin(); it != pending_approvals_.end();) {
            if (it->second.session_id == session_id
                && it->second.invocation_id == invocation_id) {
                targets.push_back(it->first);
                it = pending_approvals_.erase(it);
            } else {
                ++it;
            }
        }
    }
    const QJsonObject response = denyResponse(QStringLiteral("invocation cancelled"));
    for (quint64 request_id : targets) {
        (void)shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
            if (!rt) return axiom::Result<void>::ok();
            const std::string json =
                QJsonDocument(response).toJson(QJsonDocument::Compact).toStdString();
            return rt->hook_respond(static_cast<uint64_t>(request_id), json);
        });
    }
    return result;
}

axiom::Result<std::string> AxiomClient::exportMessages(quint64 session_id) {
    return shared_->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<std::string> {
        if (!rt) return axiom::Result<std::string>::fail(AXIOM_ERROR_INVALID_STATE,
                                                         "runtime released");
        return rt->session_export_messages(static_cast<uint64_t>(session_id));
    });
}

bool AxiomClient::completeTool(quint64 invocation_id, const QJsonObject& output) {
    const std::string json =
        QJsonDocument(output).toJson(QJsonDocument::Compact).toStdString();
    return shared_->with_runtime([&](axiom::Runtime* rt) -> bool {
        if (!rt) return false;
        return rt->tool_complete(static_cast<uint64_t>(invocation_id), json).is_ok();
    });
}

bool AxiomClient::providerEmit(quint64 request_id, const QJsonObject& chunk) {
    const std::string json =
        QJsonDocument(chunk).toJson(QJsonDocument::Compact).toStdString();
    return shared_->with_runtime([&](axiom::Runtime* rt) -> bool {
        if (!rt) return false;
        return rt->provider_emit(static_cast<uint64_t>(request_id), json).is_ok();
    });
}

bool AxiomClient::providerComplete(quint64 request_id, const QJsonObject* error) {
    std::optional<std::string> error_json;
    if (error) {
        error_json = QJsonDocument(*error).toJson(QJsonDocument::Compact).toStdString();
    }
    return shared_->with_runtime([&](axiom::Runtime* rt) -> bool {
        if (!rt) return false;
        return rt->provider_complete(static_cast<uint64_t>(request_id), error_json).is_ok();
    });
}

axiom::Result<void> AxiomClient::registerHandler(
    const std::string& tool_spec_json,
    std::function<QJsonValue(const QJsonObject&)> handler) {
    // Validate the spec first so an invalid registration never attaches the handler.
    const QJsonDocument doc = QJsonDocument::fromJson(QByteArray::fromStdString(tool_spec_json));
    if (!doc.isObject()) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT,
                                         "invalid tool spec json");
    }
    const QJsonObject spec = doc.object();
    const QJsonValue name_value = spec.value(QStringLiteral("name"));
    if (!name_value.isString() || name_value.toString().trimmed().isEmpty()) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT,
                                         "tool spec name must be a non-empty string");
    }
    if (!handler) {
        return axiom::Result<void>::fail(AXIOM_ERROR_INVALID_ARGUMENT, "handler is required");
    }
    // Register the definition; on failure the handler stays unattached (no silent
    // handler-only registration — that was the bug this API replaces).
    const auto registered = registerHostTool(tool_spec_json);
    if (!registered.is_ok()) return registered;
    const QString name = name_value.toString();
    std::lock_guard<std::mutex> lock(handlers_mutex_);
    handlers_[name] = std::move(handler);
    return axiom::Result<void>::ok();
}

void AxiomClient::unregisterHandler(const QString& tool_name) {
    std::lock_guard<std::mutex> lock(handlers_mutex_);
    handlers_.erase(tool_name);
}

void AxiomClient::subscribe(quint64 session_id, quint64 after_seq) {
    if (shared_->shutting_down()) return;
    if (streams_.count(session_id)) return;
    // Keep the runtime alive for the stream's lifetime; with_runtime gives us the
    // handle atomically with the subscription decision.
    auto stream_result = shared_->with_runtime(
        [&](axiom::Runtime* rt) -> axiom::Result<axiom::EventStream> {
            if (!rt) {
                return axiom::Result<axiom::EventStream>::fail(AXIOM_ERROR_INVALID_STATE,
                                                                "runtime released");
            }
            auto session = rt->session(static_cast<uint64_t>(session_id));
            if (!session.is_ok()) {
                return axiom::Result<axiom::EventStream>::fail(session.code, session.error);
            }
            return session->subscribe(static_cast<uint64_t>(after_seq));
        });
    if (!stream_result.is_ok()) return;
    auto shared_stream = std::make_shared<axiom::EventStream>(std::move(*stream_result));
    auto worker = std::make_shared<StreamWorker>(QPointer<AxiomClient>(this), session_id,
                                                 shared_stream);
    streams_[session_id] = StreamSlot{worker, shared_stream};
    shared_->add_worker(worker);
    connect(worker.get(), &QThread::finished, this,
            [this, session_id, raw = worker.get()]() { onWorkerFinished(session_id, raw); },
            Qt::QueuedConnection);
    worker->start();
}

void AxiomClient::unsubscribe(quint64 session_id) {
    denyApprovalsForSession(session_id, std::nullopt);
    auto it = streams_.find(session_id);
    if (it == streams_.end()) return;
    auto worker = it->second.worker;
    streams_.erase(it);
    if (worker) {
        worker->requestInterruption();
        worker->ack();
    }
}

void AxiomClient::onWorkerFinished(quint64 session_id, StreamWorker* worker) {
    auto it = streams_.find(session_id);
    if (it != streams_.end() && it->second.worker.get() == worker) {
        streams_.erase(it);
    }
    // The shared-state worker list keeps its entry until teardown joins it; nothing to
    // scrub here anymore.
}

void AxiomClient::handleToolInvocation(quint64 session_id, quint64 turn_id, quint64 invocation,
                                       const QString& name, const QJsonObject& args) {
    (void)session_id;
    (void)turn_id;
    std::function<QJsonValue(const QJsonObject&)> handler;
    {
        std::lock_guard<std::mutex> lock(handlers_mutex_);
        auto action_it = actions_.find(name);
        if (action_it != actions_.end()) {
            handler = action_it->second;
        } else {
            auto it = handlers_.find(name);
            if (it != handlers_.end()) handler = it->second;
        }
    }
    if (!handler) {
        emit toolRequested(invocation, name, args);
        return;
    }
    // The task touches only shared state: if the client is destroyed while the handler
    // runs, completion is skipped (shutting_down) and the runtime drop happens only
    // after the teardown thread joined this task.
    auto shared = shared_;
    shared->start_task([shared, invocation, handler, args]() {
        if (shared->shutting_down()) return;  // Teardown: skip host callbacks.
        const QJsonObject output = invokeHandlerOutput(handler, args);
        const std::string json =
            QJsonDocument(output).toJson(QJsonDocument::Compact).toStdString();
        (void)shared->with_runtime([&](axiom::Runtime* rt) -> axiom::Result<void> {
            if (!rt) return axiom::Result<void>::ok();
            return rt->tool_complete(static_cast<uint64_t>(invocation), json);
        });
    });
}

void AxiomClient::handleHookRequest(const QJsonObject& event_obj, const QJsonObject& data) {
    const quint64 request_id =
        static_cast<quint64>(data.value(QStringLiteral("request_id")).toDouble());
    const QString kind = data.value(QStringLiteral("kind")).toString();
    const QJsonObject payload = data.value(QStringLiteral("payload")).toObject();
    if (kind == QStringLiteral("on_tool_call") && payload.contains(QStringLiteral("approval"))) {
        const QJsonObject approval = payload.value(QStringLiteral("approval")).toObject();
        const QJsonObject call = payload.value(QStringLiteral("call")).toObject();
        const quint64 session_id =
            static_cast<quint64>(event_obj.value(QStringLiteral("session_id")).toDouble());
        const quint64 turn_id =
            static_cast<quint64>(event_obj.value(QStringLiteral("turn_id")).toDouble(0));
        const quint64 invocation =
            static_cast<quint64>(payload.value(QStringLiteral("invocation_id")).toDouble());
        const QString tool_name = call.value(QStringLiteral("name")).toString();
        const QString title = approval.value(QStringLiteral("title")).toString();
        const QString risk = approval.value(QStringLiteral("risk")).toString();
        const QJsonObject args = call.value(QStringLiteral("arguments")).toObject();
        bool interactive = false;
        {
            std::lock_guard<std::mutex> lock(approvals_mutex_);
            interactive = interactive_approval_;
        }
        if (!interactive) {
            (void)respondHook(request_id, denyResponse(QStringLiteral("approval required")));
            return;
        }
        {
            std::lock_guard<std::mutex> lock(approvals_mutex_);
            PendingApproval pending;
            pending.request_id = request_id;
            pending.session_id = session_id;
            pending.turn_id = turn_id;
            pending.invocation_id = invocation;
            pending_approvals_[request_id] = pending;
        }
        emit hookRequested(request_id, kind, payload);
        emit approvalRequested(session_id, invocation, tool_name, title, risk, args);
        return;
    }
    emit hookRequested(request_id, kind, payload);
}

void AxiomClient::onBatch(quint64 session_id, const QString& batch_json, StreamWorker* worker) {
    (void)session_id;
    const QJsonDocument doc = QJsonDocument::fromJson(batch_json.toUtf8());
    const QJsonArray events = doc.array();
    const bool active = !shared_->shutting_down();
    for (const QJsonValue& value : events) {
        const QJsonObject event_obj = value.toObject();
        emit event(event_obj);
        if (!active) continue;
        const QString type = event_obj.value(QStringLiteral("type")).toString();
        if (type == QStringLiteral("tool.invocation_requested")) {
            const QJsonObject data = event_obj.value(QStringLiteral("data")).toObject();
            const quint64 invocation =
                static_cast<quint64>(data.value(QStringLiteral("invocation_id")).toDouble());
            const QString name = data.value(QStringLiteral("tool_name")).toString();
            const QJsonObject args = data.value(QStringLiteral("arguments")).toObject();
            const quint64 event_session_id =
                static_cast<quint64>(event_obj.value(QStringLiteral("session_id")).toDouble());
            const quint64 event_turn_id =
                static_cast<quint64>(event_obj.value(QStringLiteral("turn_id")).toDouble(0));
            handleToolInvocation(event_session_id, event_turn_id, invocation, name, args);
        } else if (type == QStringLiteral("hook.request")) {
            const QJsonObject data = event_obj.value(QStringLiteral("data")).toObject();
            handleHookRequest(event_obj, data);
        }
    }
    if (worker) worker->ack();
}

bool AxiomClient::isShuttingDown() const { return shared_->shutting_down(); }

void AxiomClient::shutdown() {
    if (isShuttingDown()) return;
    shared_->mark_shutting_down();
    denyAllApprovals();
    const auto workers = shared_->teardown_workers();
    for (const auto& worker : workers) {
        if (worker) {
            worker->requestInterruption();
            worker->ack();
        }
    }
    streams_.clear();
    shared_->request_teardown(true, QPointer<AxiomClient>(this));
}
