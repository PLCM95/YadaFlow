import Foundation
import Network
import UIKit

/// Receives Coda now-playing state over loopback UDP (protocol v1,
/// see yadaflow-coda-protocol.md). Coda pushes full-state JSON packets to
/// 127.0.0.1:48271; loopback needs no local-network permission, no App
/// Group and no shared signing identity. When the Coda state is fresh it
/// takes priority over Apple Music in the dashboard music card; on timeout
/// or a bye packet the card falls back to the existing Apple Music source.
final class CodaMusicReceiver {
    static let shared = CodaMusicReceiver()

    /// Coda sends trackID as a JSON number; accept number or string so a
    /// type mismatch never drops the whole state packet (bye has no
    /// trackID, which is why only bye used to get through).
    private struct FlexibleID: Decodable {
        let value: String
        init(from decoder: Decoder) throws {
            let container = try decoder.singleValueContainer()
            if let number = try? container.decode(Int64.self) {
                value = String(number)
            } else if let text = try? container.decode(String.self) {
                value = text
            } else {
                throw DecodingError.typeMismatch(
                    String.self,
                    DecodingError.Context(codingPath: decoder.codingPath,
                                          debugDescription: "trackID must be number or string"))
            }
        }
    }

    private struct Packet: Decodable {
        let magic: String
        let v: Int
        let session: String
        let seq: Int
        let type: String
        let trackID: FlexibleID?
        let title: String?
        let artist: String?
        let album: String?
        let duration: Double?
        let elapsed: Double?
        let rate: Double?
        let ts: Double?
        let playing: Bool?
        let lyric: String?
        let cover: String?
    }

    private struct State {
        var trackID: String
        var title: String
        var artist: String
        var duration: TimeInterval
        var elapsed: TimeInterval
        var rate: Double
        var ts: TimeInterval
        var playing: Bool
        var lyric: String?
        var receivedAt: TimeInterval
    }

    /// Log sink injected by ReceiverViewController; called on `queue`,
    /// the sink is responsible for hopping to the main thread.
    var onLog: ((String) -> Void)?

    private let queue = DispatchQueue(label: "coda.music.receiver")
    private var listener: NWListener?
    private var session: String?
    private var lastSeq = 0
    private var state: State?
    private var coverCache: (trackID: String, image: UIImage)?

    private init() {}

    /// Idempotent; called from the dashboard render path when a music card
    /// is on screen. Listener failure (e.g. port taken) leaves the card on
    /// the Apple Music source and retries on the next call after failure.
    func startIfNeeded() {
        queue.async { [weak self] in
            guard let self, self.listener == nil else { return }
            let parameters = NWParameters.udp
            parameters.requiredLocalEndpoint = NWEndpoint.hostPort(
                host: NWEndpoint.Host("127.0.0.1"), port: 48271)
            guard let listener = try? NWListener(using: parameters) else {
                self.onLog?("Coda 音乐卡：UDP 48271 监听创建失败，卡片保持 Apple Music")
                return
            }
            listener.newConnectionHandler = { [weak self] connection in
                self?.receive(on: connection)
            }
            listener.stateUpdateHandler = { [weak self] state in
                if case .failed(let error) = state {
                    self?.onLog?("Coda 音乐卡：UDP 监听失败（\(error.localizedDescription)），下次投屏重试")
                    self?.queue.async { self?.listener = nil }
                }
            }
            self.listener = listener
            listener.start(queue: self.queue)
        }
    }

    private func receive(on connection: NWConnection) {
        connection.start(queue: queue)
        receiveNext(on: connection)
    }

    private func receiveNext(on connection: NWConnection) {
        connection.receiveMessage { [weak self] data, _, _, error in
            guard let self else { return }
            if let data, !data.isEmpty {
                self.handle(data)
            }
            if error == nil {
                self.receiveNext(on: connection)
            } else {
                connection.cancel()
            }
        }
    }

    private func handle(_ data: Data) {
        guard let packet = try? JSONDecoder().decode(Packet.self, from: data),
              packet.magic == "coda-yadaflow", packet.v == 1 else { return }
        if packet.session != session {
            // New Coda launch: accept immediately, its seq restarts at 1.
            session = packet.session
            lastSeq = 0
        }
        guard packet.seq > lastSeq else { return }
        lastSeq = packet.seq
        if packet.type == "bye" {
            onLog?("Coda 音乐卡：收到 bye，卡片回退 Apple Music")
            state = nil
            coverCache = nil
            return
        }
        guard packet.type == "state",
              let trackID = packet.trackID?.value, let title = packet.title else { return }
        if state?.trackID != trackID {
            onLog?("Coda 音乐卡：收到推送《\(title)》")
        }
        if state?.trackID != trackID {
            coverCache = nil
        }
        if let cover = packet.cover {
            if let coverData = Data(base64Encoded: cover),
               let image = UIImage(data: coverData) {
                if coverCache?.trackID != trackID {
                    onLog?("Coda 音乐卡：收到封面《\(title)》（\(coverData.count) 字节）")
                }
                coverCache = (trackID, image)
            } else {
                onLog?("Coda 音乐卡：封面解码失败《\(title)》（base64 \(cover.count) 字符）")
            }
        }
        state = State(
            trackID: trackID,
            title: title,
            artist: packet.artist ?? packet.album ?? "Coda",
            duration: Self.sanitized(packet.duration),
            elapsed: Self.sanitized(packet.elapsed),
            rate: packet.rate?.isFinite == true ? max(0, packet.rate ?? 0) : 0,
            ts: packet.ts ?? ProcessInfo.processInfo.systemUptime,
            playing: packet.playing ?? false,
            lyric: packet.lyric,
            receivedAt: ProcessInfo.processInfo.systemUptime
        )
    }

    private static func sanitized(_ value: Double?) -> TimeInterval {
        guard let value, value.isFinite, value > 0 else { return 0 }
        return min(value, 86_400)
    }

    /// Fresh Coda snapshot, or nil when stale/absent so the caller falls
    /// back to Apple Music. Timeout: 8s while playing, 30s while paused
    /// (a suspended Coda stops heartbeating; paused state lingers longer).
    func snapshot(isWide: Bool) -> DashboardViewController.MediaSnapshot? {
        startIfNeeded()
        return queue.sync {
            guard let state else { return nil }
            let now = ProcessInfo.processInfo.systemUptime
            let timeout: TimeInterval = state.playing ? 8 : 30
            guard now - state.receivedAt <= timeout else { return nil }
            var elapsed = state.elapsed + max(0, now - state.ts) * state.rate
            if state.duration > 0 { elapsed = min(elapsed, state.duration) }
            let secondary = isWide ? (state.lyric ?? state.artist) : state.artist
            let artwork = coverCache?.trackID == state.trackID ? coverCache?.image : nil
            return DashboardViewController.MediaSnapshot(
                title: state.title, artist: secondary, artwork: artwork,
                elapsed: elapsed, duration: state.duration,
                isPlaying: state.playing, sourceName: "Coda")
        }
    }
}
