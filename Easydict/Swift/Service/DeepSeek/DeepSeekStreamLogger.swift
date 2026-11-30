//
//  DeepSeekStreamLogger.swift
//  Easydict
//
//  Copyright © 2026 izual. All rights reserved.
//

import Foundation

// MARK: - DeepSeekStreamLogger

/// Records per-stage timings for one DeepSeek translation request.
///
/// A slow reply can come from very different places: request building, DNS/TLS
/// and connection setup (time to response head), the provider spending time on
/// hidden reasoning before any visible token, slow token pacing after the first
/// token, or a stream cut short by the 60-second idle timeout. Every event is
/// stamped against one start time with the gap since the previous event, so a
/// single app log file is enough to tell those cases apart.
///
/// Only metadata is logged: message counts, character counts, status codes,
/// response headers and short payload snippets. The API key and the full prompt
/// are never written.
final class DeepSeekStreamLogger: @unchecked Sendable {
    // MARK: Lifecycle

    init(model: String, endpoint: URL) {
        identifier = String(UUID().uuidString.prefix(8)).lowercased()
        endpointDescription = endpoint.absoluteString
        startTime = CFAbsoluteTimeGetCurrent()
        lastEventTime = startTime
        lastProgressTime = startTime

        log("start | model=\(model), endpoint=\(endpointDescription)")
    }

    // MARK: Internal

    /// Classification of one SSE event, used to attribute waiting time either to
    /// hidden reasoning deltas or to visible content deltas.
    enum Event {
        case reasoning(characters: Int)
        case content(characters: Int)
        case keepAlive
        case finish(reason: String, usage: String?)
        case done
        case undecodable(payload: String)
    }

    /// Logs the request shape. Oversized prompts and per-message character counts
    /// are the first thing to check when only some queries are slow.
    func logRequestBuilt(
        model: String,
        thinkingType: String,
        reasoningEffort: String?,
        queryType: EZQueryTextType,
        messages: [(role: String, characters: Int)],
        bodyBytes: Int,
        timeout: TimeInterval
    ) {
        let messageSummary = messages
            .map { "\($0.role):\($0.characters)" }
            .joined(separator: ",")
        log(
            "request built | model=\(model), thinking=\(thinkingType), "
                + "reasoningEffort=\(reasoningEffort ?? "none"), stream=true, "
                + "queryType=\(queryType.logDescription), "
                + "messages=[\(messageSummary)], promptCharacters=\(messages.reduce(0) { $0 + $1.characters }), "
                + "bodyBytes=\(bodyBytes), idleTimeout=\(timeout.string1f)s, "
                + "buildCost=\(elapsed)s"
        )
    }

    /// Logs the response head. The elapsed time here is the network round trip
    /// (DNS + TLS + provider queueing) before any token can arrive.
    func logResponse(_ response: URLResponse?) {
        guard let http = response as? HTTPURLResponse else {
            warn("response | not an HTTP response: \(String(describing: response))")
            return
        }

        let mimeType = http.mimeType ?? "unknown"
        let encoding = http.textEncodingName ?? "unknown"
        log(
            "response head | status=\(http.statusCode), mime=\(mimeType), "
                + "expectedMIME=text/event-stream, encoding=\(encoding), "
                + "timeToHead=\(elapsed)s, \(diagnosticHeaders(http))"
        )

        if mimeType.lowercased() != "text/event-stream" {
            warn(
                "unexpected content type \(mimeType); the stream will not decode. "
                    + "Check the endpoint: \(endpointDescription)"
            )
        }
    }

    /// Logs the first body byte. Compared with the response head timing, this
    /// separates transport latency from time the provider spends thinking.
    func logFirstByte() {
        log("first body byte | timeToFirstByte=\(elapsed)s")
    }

    /// Logs one parsed SSE event together with the pacing details that matter for
    /// perceived latency.
    func logEvent(_ event: Event) {
        let gap = CFAbsoluteTimeGetCurrent() - lastEventTime
        lastEventTime = CFAbsoluteTimeGetCurrent()
        eventCount += 1
        maxGap = max(maxGap, gap)

        switch event {
        case let .reasoning(characters):
            reasoningEventCount += 1
            reasoningCharacters += characters
            if reasoningEventCount == 1 {
                log(
                    "first reasoning delta | hiddenChars=\(characters), "
                        + "timeToFirstReasoning=\(elapsed)s, gap=\(format(gap))s"
                )
            }
        case let .content(characters):
            contentEventCount += 1
            contentCharacters += characters
            if contentEventCount == 1 {
                log(
                    "first content delta | chars=\(characters), timeToFirstToken=\(elapsed)s, "
                        + "gap=\(format(gap))s, hiddenReasoningCharsBeforeAnswer=\(reasoningCharacters)"
                )
            }
        case .keepAlive:
            keepAliveCount += 1
            // Chunks without content or reasoning are frequent (usage, empty deltas, SSE
            // pings). Only the first one and long gaps are worth a log line.
            if keepAliveCount == 1 || gap >= Self.slowGapThreshold {
                log(
                    "keep-alive event | count=\(keepAliveCount), gap=\(format(gap))s, "
                        + "elapsed=\(elapsed)s"
                )
            }
        case let .finish(reason, usage):
            if let usage {
                log("usage | \(usage)")
            }
            log(
                "finish reason | reason=\(reason), events=\(eventCount), "
                    + "contentChars=\(contentCharacters), gap=\(format(gap))s, elapsed=\(elapsed)s"
            )
            finishReasonLogged = true
        case .done:
            sawDoneSentinel = true
            log("[DONE] received | events=\(eventCount), elapsed=\(elapsed)s")
        case let .undecodable(payload):
            undecodableCount += 1
            warn(
                "undecodable SSE payload | count=\(undecodableCount), "
                    + "payload=\(Self.describe(payload)), elapsed=\(elapsed)s"
            )
        }

        // A visible pause between tokens is the most common "slow reply" symptom,
        // so every long gap is reported regardless of stream length.
        if gap >= Self.slowGapThreshold {
            warn(
                "slow SSE gap | gap=\(format(gap))s, events=\(eventCount), "
                    + "contentChars=\(contentCharacters), hiddenReasoningChars=\(reasoningCharacters), "
                    + "event=\(Self.describe(String(describing: event))), elapsed=\(elapsed)s"
            )
        }

        logProgressIfNeeded()
    }

    /// Logs the stream outcome with totals and the derived throughput, which shows
    /// whether the provider was slow overall or only before the first token.
    func logCompletion() {
        let total = max(CFAbsoluteTimeGetCurrent() - startTime, 0.0001)

        log(
            "completed | totalTime=\(format(total))s, events=\(eventCount), "
                + "contentEvents=\(contentEventCount), contentChars=\(contentCharacters), "
                + "hiddenReasoningEvents=\(reasoningEventCount), hiddenReasoningChars=\(reasoningCharacters), "
                + "keepAlives=\(keepAliveCount), undecodableEvents=\(undecodableCount), "
                + "charsPerSecond=\((Double(contentCharacters) / total).string1f), "
                + "maxGap=\(format(maxGap))s, sawDone=\(sawDoneSentinel), "
                + "finishReasonLogged=\(finishReasonLogged)"
        )

        // An abrupt end is either the provider closing the stream after `finish_reason`
        // (normal) or the idle timeout / a proxy cutting the connection (the cause of a
        // stalled reply). Only the second case is worth a warning.
        if !sawDoneSentinel, !finishReasonLogged {
            warn(
                "stream ended without [DONE] or finish_reason | elapsed=\(elapsed)s, "
                    + "idleTimeout=\(AppConstants.llmRequestTimeoutInterval.string1f)s; "
                    + "the provider or network most likely closed the stream early"
            )
        }

        if contentEventCount == 0 {
            warn(
                "no visible content received | hiddenReasoningChars=\(reasoningCharacters); "
                    + "when reasoning is enabled the provider can spend the whole request on hidden reasoning"
            )
        }
    }

    /// Logs a failure with the URL error code meaning, since a timeout and a
    /// dropped connection look identical in the UI but have different causes.
    func logFailure(_ error: Error) {
        let nsError = error as NSError
        var detail = "domain=\(nsError.domain), code=\(nsError.code)"

        if nsError.domain == NSURLErrorDomain {
            detail += ", meaning=\(Self.urlErrorMeaning(nsError.code))"
        }
        if let underlying = nsError.userInfo[NSUnderlyingErrorKey] as? NSError {
            detail += ", underlying=\(underlying.domain)/\(underlying.code)"
        }

        warn(
            "failed | elapsed=\(elapsed)s, events=\(eventCount), contentChars=\(contentCharacters), "
                + "hiddenReasoningChars=\(reasoningCharacters), lastEventAgo=\(format(lastEventGap))s, "
                + "\(detail), error=\(Self.describe(error.localizedDescription))"
        )
    }

    func logCancellation() {
        log(
            "cancelled | elapsed=\(elapsed)s, events=\(eventCount), "
                + "contentChars=\(contentCharacters), hiddenReasoningChars=\(reasoningCharacters)"
        )
    }

    /// Logs a non-2xx response together with the bounded provider error body.
    func logHTTPError(status: Int, body: String, isTruncated: Bool) {
        warn(
            "HTTP error | status=\(status), timeToHead=\(elapsed)s, "
                + "bodyTruncated=\(isTruncated), bodyText=\(Self.describe(body, limit: 1000))"
        )
    }

    /// Logs local decode cost, so a slow local parse path can be ruled out.
    func logLocalCost(_ cost: TimeInterval, label: String) {
        guard cost >= Self.slowLocalCostThreshold else { return }
        warn("slow local work | stage=\(label), cost=\(format(cost))s, events=\(eventCount)")
    }

    // MARK: Private

    /// Gap between events that users notice as a stalled reply, in seconds.
    private static let slowGapThreshold: TimeInterval = 1
    /// Local parse cost high enough to blame Easydict instead of the provider.
    private static let slowLocalCostThreshold: TimeInterval = 0.5
    /// Heartbeat interval for long streams, so pacing stays visible without
    /// logging every delta.
    private static let progressInterval: TimeInterval = 3

    /// Response headers that carry provider-side timing or tracing information.
    private static let diagnosticHeaders = [
        "x-request-id",
        "x-ds-trace-id",
        "server-timing",
        "cf-ray",
        "cf-cache-status",
        "retry-after",
        "x-ratelimit-remaining-requests",
        "x-ratelimit-remaining-tokens",
    ]
    /// Response headers worth logging even though their values are unstable.
    private static let diagnosticHeaderMaxLength = 120

    private let identifier: String
    private let endpointDescription: String

    private let startTime: CFAbsoluteTime

    /// Guards log output only. The stream event counters below are mutated from the
    /// single task that consumes the response body, so they need no lock; only the
    /// `logInfo`/`logWarn` sinks are shared with the rest of the app.
    private let lock = NSLock()

    private var lastEventTime: CFAbsoluteTime
    private var lastProgressTime: CFAbsoluteTime
    private var eventCount = 0
    private var contentEventCount = 0
    private var reasoningEventCount = 0
    private var contentCharacters = 0
    private var reasoningCharacters = 0
    private var keepAliveCount = 0
    private var undecodableCount = 0
    private var maxGap: TimeInterval = 0
    private var sawDoneSentinel = false
    private var finishReasonLogged = false

    private var elapsed: String {
        format(CFAbsoluteTimeGetCurrent() - startTime)
    }

    private var lastEventGap: TimeInterval {
        CFAbsoluteTimeGetCurrent() - lastEventTime
    }

    private func format(_ interval: TimeInterval) -> String {
        interval.string3f
    }

    private func diagnosticHeaders(_ response: HTTPURLResponse) -> String {
        let pairs = Self.diagnosticHeaders.compactMap { name -> String? in
            guard let value = response.value(forHTTPHeaderField: name) else { return nil }
            return "\(name)=\(Self.describe(value, limit: Self.diagnosticHeaderMaxLength))"
        }
        return pairs.isEmpty ? "diagnosticHeaders=none" : pairs.joined(separator: ", ")
    }

    private func logProgressIfNeeded() {
        let now = CFAbsoluteTimeGetCurrent()
        guard now - lastProgressTime >= Self.progressInterval else { return }
        lastProgressTime = now
        log(
            "progress | elapsed=\(elapsed)s, events=\(eventCount), "
                + "contentChars=\(contentCharacters), hiddenReasoningChars=\(reasoningCharacters)"
        )
    }

    /// Collapses newlines and clamps length so a single log line stays readable.
    private static func describe(_ text: String, limit: Int = 300) -> String {
        let collapsed = text
            .replacingOccurrences(of: "\r\n", with: " ")
            .replacingOccurrences(of: "\n", with: " ")
            .replacingOccurrences(of: "\r", with: " ")
        guard collapsed.count > limit else { return collapsed }
        return String(collapsed.prefix(limit)) + "…(\(collapsed.count) chars)"
    }

    /// Human-readable meaning for the URL error codes that show up as slow replies.
    private static func urlErrorMeaning(_ code: Int) -> String {
        switch code {
        case NSURLErrorTimedOut:
            "timeout: the provider sent nothing for the idle timeout interval"
        case NSURLErrorCannotFindHost, NSURLErrorDNSLookupFailed:
            "DNS failure"
        case NSURLErrorCannotConnectToHost:
            "cannot connect to host"
        case NSURLErrorNetworkConnectionLost:
            "connection lost mid-stream"
        case NSURLErrorNotConnectedToInternet:
            "offline"
        case NSURLErrorSecureConnectionFailed, NSURLErrorServerCertificateUntrusted:
            "TLS handshake or certificate failure"
        case NSURLErrorCancelled:
            "cancelled"
        default:
            "see NSURLError.h"
        }
    }

    private func log(_ message: String) {
        lock.withLock {
            logInfo("[DeepSeek #\(identifier)] \(message)")
        }
    }

    private func warn(_ message: String) {
        lock.withLock {
            logWarn("[DeepSeek #\(identifier)] \(message)")
        }
    }
}

// MARK: - EZQueryTextType + DeepSeekLogging

extension EZQueryTextType {
    /// Readable query-type names for diagnostic logs.
    var logDescription: String {
        var names: [String] = []
        if contains(.translation) { names.append("translation") }
        if contains(.dictionary) { names.append("dictionary") }
        if contains(.sentence) { names.append("sentence") }
        return names.isEmpty ? "none(\(rawValue))" : names.joined(separator: "+")
    }
}
