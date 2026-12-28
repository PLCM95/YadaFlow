import Foundation
import Network
import UIKit

/// Receives Coda now-playing state (scheme C, 2026-12-29):
/// event-driven loopback UDP packets to 127.0.0.1:48271 (no Coda
/// heartbeat anymore — it killed Coda on foreground return), plus an
/// App Group snapshot (group.wow.caicai.coda; both apps signed with
/// the same Apple ID) holding the same JSON + cover.jpg, read on
/// Darwin notification and whenever the file changes, so the card
/// keeps the last state while Coda is suspended. If the group
/// container is unavailable, UDP events alone still work. Progress
/// is interpolated locally from elapsed/ts/rate.
///
/// Source lock (sun 定版): the card shows whichever source was last
/// actively used and never auto-switches. A playing Coda packet locks the
/// card to Coda; pausing keeps the Coda state on the card indefinitely
/// (a suspended Coda stops heartbeating, so no expiry), and a bye leaves
/// the card frame with empty/placeholder content instead of falling back
/// to Apple Music. Apple Music takes over only when it is actually
/// playing while Coda is not (see `noteApplePlaying`), and a later
/// playing Coda packet locks back to Coda. Before any Coda contact the
/// card behaves as upstream (Apple Music).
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
        let coverId: String?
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
        var coverId: String?
        var receivedAt: TimeInterval
    }

    /// Log sink injected by ReceiverViewController; called on `queue`,
    /// the sink is responsible for hopping to the main thread.
    var onLog: ((String) -> Void)?

    /// Which source the music card is locked to. `.none` until first
    /// contact with either source; only an actively playing source can
    /// steal the lock, paused packets never do.
    private enum ActiveSource { case none, coda, apple }

    private let queue = DispatchQueue(label: "coda.music.receiver")
    private var listener: NWListener?
    private var session: String?
    private var lastSeq = 0
    private var state: State?
    private var coverCache: (trackID: String, image: UIImage)?
    private var activeSource: ActiveSource = .none
    /// Recent covers by trackID: a state packet without cover (or a
    /// return to a previous track) must not blank the artwork.
    private var coverByTrack: [String: UIImage] = [:]
    private var darwinObserverRegistered = false
    private var lastSnapshotModDate: Date?

    static let appGroupID = "group.wow.caicai.coda"
    static let darwinNotificationName = "wow.caicai.coda.yadaflow.state" 

    private init() {}

    /// Idempotent; called from the dashboard render path when a music card
    /// is on screen. Listener failure (e.g. port taken) leaves the card on
    /// the Apple Music source and retries on the next call after failure.
    func startIfNeeded() {
        queue.async { [weak self] in
            guard let self else { return }
            self.registerDarwinObserverLocked()
            self.refreshSnapshotLocked()
            guard self.listener == nil else { return }
            let parameters = NWParameters.udp
            parameters.requiredLocalEndpoint = NWEndpoint.hostPort(
                host: NWEndpoint.Host("127.0.0.1"), port: 48271)
            guard let listener = try? NWListener(using: parameters) else {
                self.onLog?("Coda 音乐卡：UDP 48271 监听创建失败")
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
        guard let packet = try? JSONDecoder().decode(Packet.self, from: data) else { return }
        apply(packet, snapshotCover: nil)
    }

    /// Shared apply path for UDP packets and App Group snapshots.
    /// seq/session guard makes the two channels idempotent.
    private func apply(_ packet: Packet, snapshotCover: UIImage?) {
        guard packet.magic == "coda-yadaflow", packet.v == 1 else { return }
        if packet.session != session {
            // New Coda launch: accept immediately, its seq restarts at 1.
            session = packet.session
            lastSeq = 0
        }
        guard packet.seq > lastSeq else { return }
        lastSeq = packet.seq
        if packet.type == "bye" {
            // No info: card frame stays, content empties. The lock stays
            // on Coda (no Apple Music fallback) until Apple Music is
            // actually played or Coda pushes again.
            onLog?("Coda 音乐卡：收到 bye，卡片清空（不切 Apple Music）")
            state = nil
            if activeSource == .none { activeSource = .coda }
            return
        }
        guard packet.type == "state",
              let trackID = packet.trackID?.value, let title = packet.title else { return }
        if state?.trackID != trackID {
            onLog?("Coda 音乐卡：收到推送《\(title)》")
        }
        if coverCache?.trackID != trackID {
            coverCache = coverByTrack[trackID].map { (trackID, $0) }
            if coverCache == nil, packet.cover == nil {
                onLog?("Coda 音乐卡：切歌《\(title)》暂无封面，等待 Coda 补发")
            }
        }
        if let cover = packet.cover {
            if let coverData = Data(base64Encoded: cover),
               let image = UIImage(data: coverData) {
                if coverCache?.trackID != trackID {
                    onLog?("Coda 音乐卡：收到封面《\(title)》（\(coverData.count) 字节）")
                }
                coverCache = (trackID, image)
                coverByTrack[trackID] = image
                if coverByTrack.count > 8 { coverByTrack.removeValue(forKey: coverByTrack.keys.first ?? trackID) }
            } else {
                onLog?("Coda 音乐卡：封面解码失败《\(title)》（base64 \(cover.count) 字符）")
            }
        }
        if coverCache?.trackID != trackID, let snapshotCover {
            coverCache = (trackID, snapshotCover)
            coverByTrack[trackID] = snapshotCover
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
            coverId: packet.coverId,
            receivedAt: ProcessInfo.processInfo.systemUptime
        )
        // Only active playback steals the lock. A paused packet locks
        // only on first contact, so Coda's paused packet can never
        // pull the card back after the user switched to Apple Music.
        if state?.playing == true || activeSource == .none {
            activeSource = .coda
        }
    }

    private static let darwinCallback: CFNotificationCallback = { _, observer, _, _, _ in
        guard let observer else { return }
        let receiver = Unmanaged<CodaMusicReceiver>.fromOpaque(observer).takeUnretainedValue()
        receiver.queue.async { receiver.refreshSnapshotLocked() }
    }

    private func registerDarwinObserverLocked() {
        guard !darwinObserverRegistered else { return }
        darwinObserverRegistered = true
        CFNotificationCenterAddObserver(
            CFNotificationCenterGetDarwinNotifyCenter(),
            Unmanaged.passUnretained(self).toOpaque(),
            Self.darwinCallback,
            Self.darwinNotificationName as CFString,
            nil, .deliverImmediately)
    }

    /// Read App Group snapshot if it changed since last read.
    /// Called only on `queue`.
    private func refreshSnapshotLocked() {
        guard let container = FileManager.default
            .containerURL(forSecurityApplicationGroupIdentifier: Self.appGroupID) else { return }
        let stateURL = container.appendingPathComponent("yadaflow-state.json")
        let modDate = (try? FileManager.default.attributesOfItem(atPath: stateURL.path))?[.modificationDate] as? Date
        guard modDate != lastSnapshotModDate else { return }
        lastSnapshotModDate = modDate
        guard let data = try? Data(contentsOf: stateURL),
              let packet = try? JSONDecoder().decode(Packet.self, from: data) else { return }
        var snapshotCover: UIImage?
        if packet.type == "state", packet.cover == nil,
           let coverData = try? Data(contentsOf: container.appendingPathComponent("yadaflow-cover.jpg")) {
            snapshotCover = UIImage(data: coverData)
        }
        apply(packet, snapshotCover: snapshotCover)
    }

    private static func sanitized(_ value: Double?) -> TimeInterval {
        guard let value, value.isFinite, value > 0 else { return 0 }
        return min(value, 86_400)
    }

    /// What the dashboard should do about the music card this frame.
    enum CardDecision {
        /// Show this Coda snapshot (playing or paused-locked).
        case coda(DashboardViewController.MediaSnapshot)
        /// Locked to Coda but no info (bye): card frame with empty
        /// content, never Apple Music.
        case empty
        /// Not locked to Coda: caller may use Apple Music, and must
        /// report back via `noteApplePlaying()` if it is playing.
        case appleAllowed
    }

    /// True while Coda packets are arriving with playing=true. Used by
    /// the dashboard to decide whether Apple Music playback may take
    /// over the lock.
    var codaFreshPlaying: Bool {
        queue.sync {
            guard let state, state.playing else { return false }
            // No heartbeat anymore: playing is extrapolated from the
            // anchor until the track would have ended.
            let now = ProcessInfo.processInfo.systemUptime
            let elapsed = state.elapsed + max(0, now - state.ts) * state.rate
            return state.duration <= 0 || elapsed < state.duration
        }
    }

    /// Apple Music is actually playing while Coda is not: it becomes
    /// the last-used source. Pausing Apple afterwards keeps Apple on
    /// the card; Coda's paused heartbeat does not steal it back.
    func noteApplePlaying() {
        queue.async { [weak self] in self?.activeSource = .apple }
    }

    /// Locked-source decision for one render frame. No expiry: a paused
    /// Coda state stays on the card indefinitely. A playing state with
    /// no further events (Coda killed/suspended mid-play) extrapolates
    /// to track end, then freezes as paused instead of switching.
    func cardDecision(isWide: Bool) -> CardDecision {
        startIfNeeded()
        return queue.sync {
            refreshSnapshotLocked()
            // No TTL unlock (sun 定版): Coda paused/suspended sends
            // nothing; lock holds indefinitely, never auto-switch.
            guard activeSource == .coda else { return .appleAllowed }
            guard let state else { return .empty }
            let now = ProcessInfo.processInfo.systemUptime
            // Event-driven (no heartbeat): extrapolate playing
            // progress locally; at track end it freezes as paused
            // instead of switching sources (source lock 定版).
            var elapsed = state.elapsed
            if state.playing {
                elapsed += max(0, now - state.ts) * state.rate
            }
            if state.duration > 0 { elapsed = min(elapsed, state.duration) }
            let playing = state.playing && (state.duration <= 0 || elapsed < state.duration)
            let artwork = coverCache?.trackID == state.trackID ? coverCache?.image : nil
            return .coda(DashboardViewController.MediaSnapshot(
                title: state.title, artist: state.artist, artwork: artwork,
                elapsed: elapsed, duration: state.duration,
                isPlaying: playing, sourceName: "Coda"))
        }
    }
}
