// Qt adapter destruction-contract test:
//  (a) deleting the client from the GUI thread while a pool task is blocked
//      waiting on the GUI thread must not deadlock (bounded destructor);
//  (b) registerHandler with an invalid tool spec must fail without attaching
//      the handler (the manual toolRequested signal path stays available).
#include "AxiomClient.h"

#include <QCoreApplication>
#include <QJsonObject>
#include <QTimer>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <thread>

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK failed at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::exit(1);                                                        \
        }                                                                        \
    } while (0)

static QJsonObject chunk(const char* type, QJsonObject fields = {}) {
    fields.insert(QStringLiteral("type"), QString::fromUtf8(type));
    return fields;
}

// (a) GUI-thread destruction while a handler blocks on the GUI thread.
static bool run_destruction_stress(int& argc, char** argv) {
    QCoreApplication app(argc, argv);
    bool passed = false;

    auto runtime_result = axiom::Runtime::create("{}");
    CHECK(runtime_result.is_ok());
    auto* client = new AxiomClient(std::make_unique<axiom::Runtime>(std::move(*runtime_result)));
    CHECK(client->registerProviderBridge("{\"id\":\"script\"}").is_ok());
    quint64 session_id = 0;
    CHECK(client->createSession(
              "{\"profile\":{\"provider_id\":\"script\",\"model\":\"fixture\","
              "\"tools\":[\"echo\"]}}",
              &session_id)
              .is_ok());

    std::mutex gate_mutex;
    std::condition_variable gate_cv;
    bool gate_open = false;

    const std::string echo_spec =
        "{\"name\":\"echo\",\"description\":\"Echo\",\"parameters\":{\"type\":\"object\","
        "\"properties\":{\"text\":{\"type\":\"string\"}},\"required\":[\"text\"]}}";
    // The handler blocks the pool task on a round-trip to the GUI thread, exactly
    // the shape that deadlocked when the destructor joined before interrupting.
    CHECK(client->registerHandler(echo_spec, [&](const QJsonObject&) -> QJsonValue {
        QMetaObject::invokeMethod(
            client, []() {}, Qt::BlockingQueuedConnection);
        std::unique_lock<std::mutex> lock(gate_mutex);
        gate_cv.wait(lock, [&]() { return gate_open; });
        return QJsonValue(QStringLiteral("echo"));
    }).is_ok());

    QObject::connect(client, &AxiomClient::event, client,
                     [&](const QJsonObject& event) {
                         const QString type = event.value(QStringLiteral("type")).toString();
                         if (type == QStringLiteral("provider.request")) {
                             const quint64 rid = static_cast<quint64>(
                                 event.value(QStringLiteral("data"))
                                     .toObject()
                                     .value(QStringLiteral("request_id"))
                                     .toDouble());
                             QJsonObject delta = chunk("tool_call_delta");
                             delta.insert(QStringLiteral("index"), 0);
                             delta.insert(QStringLiteral("id"), QStringLiteral("call_1"));
                             delta.insert(QStringLiteral("name"), QStringLiteral("echo"));
                             delta.insert(QStringLiteral("arguments_delta"),
                                          QStringLiteral("{\"text\":\"go\"}"));
                             CHECK(client->providerEmit(rid, delta));
                             QJsonObject finish = chunk("finish");
                             finish.insert(QStringLiteral("reason"), QStringLiteral("tool_calls"));
                             CHECK(client->providerEmit(rid, finish));
                             CHECK(client->providerComplete(rid, nullptr));
                         }
                     });

    client->subscribe(session_id, 0);
    CHECK(client->submit(session_id, "{\"text\":\"go\"}").is_ok());

    QTimer::singleShot(3000, &app, [&]() {
        std::fprintf(stderr, "teardown stress timed out\n");
        std::exit(1);
    });

    // Wait until the pool task is inside the handler, then delete from the GUI
    // thread — the worst-case destructor entry point.
    QTimer::singleShot(300, &app, [&]() {
        const auto started = std::chrono::steady_clock::now();
        delete client;  // Must return even though a pool task waits on this thread.
        const auto elapsed = std::chrono::steady_clock::now() - started;
        CHECK(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count() < 5000);
        // Unblock anything still parked on the gate so the process can exit.
        {
            std::lock_guard<std::mutex> lock(gate_mutex);
            gate_open = true;
        }
        gate_cv.notify_all();
        passed = true;
        app.quit();
    });
    app.exec();
    return passed;
}

// (b) registerHandler with an invalid spec fails and attaches nothing.
static bool run_register_validation(int& argc, char** argv) {
    QCoreApplication app(argc, argv);
    bool passed = false;
    bool manual_signal_seen = false;

    auto runtime_result = axiom::Runtime::create("{}");
    CHECK(runtime_result.is_ok());
    auto* client = new AxiomClient(std::make_unique<axiom::Runtime>(std::move(*runtime_result)));
    CHECK(client->registerProviderBridge("{\"id\":\"script\"}").is_ok());
    const std::string manual_spec =
        "{\"name\":\"manual\",\"description\":\"Manual\",\"parameters\":{\"type\":\"object\","
        "\"properties\":{\"text\":{\"type\":\"string\"}},\"required\":[\"text\"]}}";
    CHECK(client->registerHostTool(manual_spec).is_ok());
    quint64 session_id = 0;
    CHECK(client->createSession(
              "{\"profile\":{\"provider_id\":\"script\",\"model\":\"fixture\","
              "\"tools\":[\"manual\"]}}",
              &session_id)
              .is_ok());

    // Malformed JSON: must fail, must not attach the handler.
    CHECK(!client
               ->registerHandler("not-a-json-object",
                                 [](const QJsonObject&) -> QJsonValue { return {}; })
               .is_ok());
    // Structurally valid JSON but not an object: must also fail.
    CHECK(!client
               ->registerHandler("[1,2,3]",
                                 [](const QJsonObject&) -> QJsonValue { return {}; })
               .is_ok());

    // The tool stays on the manual path: no handler swallowed the invocation.
    QObject::connect(client, &AxiomClient::toolRequested, client,
                     [&](quint64 invocation, const QString& name, const QJsonObject& args) {
                         if (name == QStringLiteral("manual")) {
                             manual_signal_seen = true;
                             QJsonObject output;
                             output.insert(QStringLiteral("is_error"), false);
                             output.insert(QStringLiteral("result"),
                                           args.value(QStringLiteral("text")));
                             CHECK(client->completeTool(invocation, output));
                         }
                     });
    QObject::connect(client, &AxiomClient::event, client,
                     [&](const QJsonObject& event) {
                         const QString type = event.value(QStringLiteral("type")).toString();
                         if (type == QStringLiteral("provider.request")) {
                             const quint64 rid = static_cast<quint64>(
                                 event.value(QStringLiteral("data"))
                                     .toObject()
                                     .value(QStringLiteral("request_id"))
                                     .toDouble());
                             QJsonObject delta = chunk("tool_call_delta");
                             delta.insert(QStringLiteral("index"), 0);
                             delta.insert(QStringLiteral("id"), QStringLiteral("call_1"));
                             delta.insert(QStringLiteral("name"), QStringLiteral("manual"));
                             delta.insert(QStringLiteral("arguments_delta"),
                                          QStringLiteral("{\"text\":\"S\"}"));
                             CHECK(client->providerEmit(rid, delta));
                             QJsonObject finish = chunk("finish");
                             finish.insert(QStringLiteral("reason"), QStringLiteral("tool_calls"));
                             CHECK(client->providerEmit(rid, finish));
                             CHECK(client->providerComplete(rid, nullptr));
                         } else if (type == QStringLiteral("turn.completed")) {
                             passed = true;
                             QTimer::singleShot(0, client, [&]() { client->shutdown(); });
                         }
                     });
    QObject::connect(client, &AxiomClient::closed, &app, [&]() { app.quit(); });

    QTimer::singleShot(15000, &app, [&]() { app.exit(1); });
    client->subscribe(session_id, 0);
    QTimer::singleShot(20, &app, [&]() {
        CHECK(client->submit(session_id, "{\"text\":\"go\"}").is_ok());
    });
    app.exec();
    CHECK(manual_signal_seen);
    CHECK(passed);
    delete client;
    return true;
}

int main(int argc, char** argv) {
    CHECK(run_destruction_stress(argc, argv));
    std::printf("teardown stress ok\n");
    CHECK(run_register_validation(argc, argv));
    std::printf("register validation ok\n");
    std::printf("qt_teardown_test ok\n");
    return 0;
}
