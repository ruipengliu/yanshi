// 移动端绑定层的冒烟测试，由 internal/e2e（TestMobileSwift）启动网关后运行：
//
//   YANSHI_URL=ws://…/v2/connect YANSHI_TOKEN=… .build/release/Smoke
//
// 同一条连接既是 Node（声明原生能力 take_note）又是会话客户端：创建 Session、订阅、提交 "call take_note"，
// 等到 Run 完成且助手看到能力的结果。成功时输出 "ok"。

import Foundation
import SwiftProtobuf
import Yanshi

let env = ProcessInfo.processInfo.environment
guard let url = env["YANSHI_URL"], let token = env["YANSHI_TOKEN"] else {
    fatalError("YANSHI_URL and YANSHI_TOKEN are required")
}

func check(_ cond: Bool, _ what: String) {
    if !cond {
        FileHandle.standardError.write("smoke: \(what)\n".data(using: .utf8)!)
        exit(1)
    }
}

final class Tokens: NSObject, YanshiTokenSourceProtocol {
    private let value: String
    init(_ value: String) { self.value = value }
    func token() -> String { value }
}

final class Connected: NSObject, YanshiConnectionObserverProtocol {
    let ready = DispatchSemaphore(value: 0)
    func onConnected(_ label: String?) { ready.signal() }
}

final class TakeNote: NSObject, YanshiCapabilityHandlerProtocol {
    func execute(_ invoke: Data?) throws -> Data {
        let inv = try Yanshi_V2_Invoke(serializedBytes: invoke ?? Data())
        var result = Yanshi_V2_InvokeResult()
        result.callID = inv.callID
        var block = Yanshi_V2_ContentBlock()
        block.text.text = "note from swift"
        result.content = [block]
        return try result.serializedData()
    }
}

/// 回调在 SDK 的线程中调用：用锁保护，测试线程轮询。
final class View: NSObject, YanshiSessionHandlerProtocol {
    private let lock = NSLock()
    private var events: [Yanshi_V2_Event] = []
    private var deltas = 0

    func onEvent(_ event: Data?) {
        guard let e = try? Yanshi_V2_Event(serializedBytes: event ?? Data()) else { return }
        lock.withLock { events.append(e) }
    }
    func onDelta(_ delta: Data?) { lock.withLock { deltas += 1 } }
    func onPresence(_ presence: Data?) {}
    func onEnded(_ reason: String?) {}

    var completed: Bool {
        lock.withLock {
            events.contains {
                if case .proposalAccepted(let p) = $0.payload {
                    return p.controlKind == .done
                }
                return false
            }
        }
    }
    var assistantText: String {
        lock.withLock {
            events.compactMap { e -> String? in
                if case .outputDelivered(let m) = e.payload {
                    return m.safetyProjection.texts.joined()
                }
                return nil
            }.last ?? ""
        }
    }
    func confirmed(_ streamID: String, generation: UInt64, samples: UInt64) -> Bool {
        lock.withLock {
            events.contains { event in
                guard case .streamEvidenceRecorded(let evidence) = event.payload else { return false }
                return evidence.streamID == streamID && evidence.generation == generation &&
                    evidence.hasPlayedThrough && evidence.playedThrough == samples &&
                    evidence.receivedThrough == samples && evidence.missingChunks.isEmpty
            }
        }
    }

    var seqs: [UInt64] { lock.withLock { events.map(\.seq) } }
}

final class Voice: NSObject, YanshiCallHandlerProtocol {
    private let lock = NSLock()
    private var events: [Yanshi_V2_CallEvent] = []

    func onCallEvent(_ data: Data?) {
        guard let event = try? Yanshi_V2_CallEvent(serializedBytes: data ?? Data()) else { return }
        lock.withLock { events.append(event) }
    }

    func onCallCancelled(_ callID: String?, cancel: Data?) {}

    var ready: Bool {
        lock.withLock { events.contains { if case .ready(let ready) = $0.kind { ready.outputSampleRate == 24000 } else { false } } }
    }
    var streamID: String? {
        lock.withLock {
            for event in events {
                if case .ready(let info) = event.kind, info.effectiveFeatures.renderedSampleAck {
                    return info.streamID
                }
            }
            return nil
        }
    }

    // 用测试播放器逐片消费 PCM，独立核对片序和源采样，不能把网关声明的总量直接当作实播量。
    func consumeResponse() -> (generation: UInt64, samples: UInt64)? {
        lock.withLock {
            var samples: UInt64 = 0
            var chunks: UInt64 = 0
            var generation: UInt64 = 0
            for event in events {
                switch event.kind {
                case .audio(let audio):
                    if generation == 0 { generation = audio.generation }
                    check(audio.generation == generation && audio.startSample == samples, "audio timeline")
                    chunks += 1
                    samples += UInt64(audio.pcm.count / 2)
                    check(audio.chunkSeq == chunks && audio.endSample == samples, "audio counters")
                case .responseDone(let done):
                    check(generation > 0 && samples > 0 && generation == done.generation, "response generation")
                    check(chunks == done.totalChunks && samples == done.totalSamples, "response size")
                    return (generation, samples)
                default:
                    break
                }
            }
            return nil
        }
    }

    var hasAudio: Bool {
        lock.withLock { events.contains { if case .audio(let audio) = $0.kind { !audio.pcm.isEmpty } else { false } } }
    }
    var hungUp: Bool {
        lock.withLock { events.contains { if case .ended(let ended) = $0.kind { ended.reason == "hangup" } else { false } } }
    }
}

func request(_ client: YanshiClient, _ req: Yanshi_V2_ClientRequest) throws -> Yanshi_V2_ClientResponse {
    let resp = try Yanshi_V2_ClientResponse(serializedBytes: client.request(req.serializedData(), timeoutMillis: 5000))
    check(!resp.hasError, "request failed: \(resp.error.code) \(resp.error.message)")
    return resp
}

func until(_ what: String, _ cond: () -> Bool) {
    let deadline = Date().addingTimeInterval(10)
    while !cond() {
        check(Date() < deadline, "timed out waiting for \(what)")
        Thread.sleep(forTimeInterval: 0.01)
    }
}

let cfg = YanshiConfig()
cfg.url = url
cfg.nodeID = "iphone-swift"
cfg.label = "iPhone"
cfg.kind = "phone"
cfg.renderedSampleAck = true
cfg.ledgerDir = FileManager.default.temporaryDirectory.appendingPathComponent("yanshi-smoke-\(getpid())").path
guard let client = YanshiClient(cfg) else { fatalError("no client") }
client.setTokenSource(Tokens(token))
let connected = Connected()
client.setObserver(connected)

var spec = Yanshi_V2_CapabilitySpec()
spec.name = "take_note"
spec.description_p = "记一条笔记"
spec.idempotent = true
spec.risk = .low
try client.addCapability(spec.serializedData(), handler: TakeNote())
try client.start()
check(connected.ready.wait(timeout: .now() + 5) == .success, "not connected")

var create = Yanshi_V2_ClientRequest()
create.createSession.targetID = "dev"
create.createSession.idempotencyKey = UUID().uuidString
let sid = try request(client, create).sessionID
check(!sid.isEmpty, "no session")
let replay = try request(client, create).sessionID
check(replay == sid, "same creation key returned another session")

let view = View()
let sub = try client.subscribe(sid, afterSeq: 0, handler: view)
client.setActivity(sid, focused: true, typing: false)

let submitted = try Yanshi_V2_ClientResponse(serializedBytes: client.submitText(sid, text: "call take_note", timeoutMillis: 5000))
check(!submitted.execID.isEmpty, "submit returned no execution")
until("the execution completes", { view.completed })
check(view.assistantText == "done: note from swift", "assistant saw \(view.assistantText)")
check(view.seqs == Array(1...UInt64(view.seqs.count)), "events are not contiguous: \(view.seqs)")

// 网关拒绝的请求以响应中的 error 表示。
var decide = Yanshi_V2_ClientRequest()
decide.decide.sessionID = "nope"
decide.decide.effectID = "x"
let rejected = try Yanshi_V2_ClientResponse(serializedBytes: client.request(decide.serializedData(), timeoutMillis: 5000))
check(rejected.error.code == "not_found", "decide on a missing session: \(rejected)")

// 用假语音模型验证 CallEvent protobuf、上行 PCM 与原生控制绑定。
let voice = Voice()
var callError: NSError?
let callID = client.startCall(sid, renderedSampleAck: false, timeoutMillis: 5000, handler: voice, error: &callError)
check(callError == nil && !callID.isEmpty, "start call failed: \(String(describing: callError))")
until("call is ready", { voice.ready })
var pcm = Data("utt:你好".utf8)
pcm.append(Data(repeating: 0, count: 640 - pcm.count))
try client.sendCallAudio(callID, pcm: pcm)
until("call audio arrives", { voice.hasAudio })
check(!client.reportCallConsumed(callID, generation: 1, through: 0), "player evidence was not negotiated")
try client.hangupCall(callID)
until("call ends", { voice.hungUp })

// 同一连接第二次通话显式启用消费回报，验证从原生绑定到网关事件日志的往返。
let player = Voice()
let second = client.startCall(sid, renderedSampleAck: true, timeoutMillis: 5000, handler: player, error: &callError)
check(callError == nil && !second.isEmpty && second != callID, "restart call failed")
until("player negotiated", { player.streamID?.isEmpty == false })
try client.sendCallAudio(second, pcm: pcm)
until("response complete", { player.consumeResponse() != nil })
guard let response = player.consumeResponse(), let streamID = player.streamID else { fatalError("no audio") }
let generation = Int64(response.generation)
let through = Int64(response.samples)
check(!client.reportCallConsumed(callID, generation: generation, through: through), "old call accepted evidence")
check(!client.reportCallConsumed(second, generation: generation, through: through + 1), "out-of-range consumption")
check(client.reportCallConsumed(second, generation: generation, through: through), "consumption was rejected")
check(client.callPlaybackDrained(second, generation: generation), "drain was rejected")
check(!client.callPlaybackDrained(second, generation: generation), "duplicate drain was accepted")
until("gateway evidence", { view.confirmed(streamID, generation: response.generation, samples: response.samples) })
try client.hangupCall(second)
until("second call ends", { player.hungUp })

sub.cancel()
client.stop()
print("ok")
