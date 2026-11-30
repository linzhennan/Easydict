//
//  DeepSeekService.swift
//  Easydict
//
//  Created by GarethNg on 2025/2/19.
//  Copyright © 2025 izual. All rights reserved.
//

import Defaults
import Foundation

// MARK: - DeepSeekService

/// DeepSeek translation service. Layers DeepSeek V4 reasoning parameters
/// (`thinking.type` and `reasoning_effort`) on top of the OpenAI-compatible
/// streaming pipeline as a model-agnostic per-service setting, so current
/// and future DeepSeek models opt in without code changes.
@objc(EZDeepSeekService)
class DeepSeekService: OpenAIService {
    // MARK: Public

    public override func cancelStream() {
        currentTask?.cancel()
    }

    public override func name() -> String {
        NSLocalizedString("deepseek_translate", comment: "")
    }

    public override func serviceType() -> ServiceType {
        .deepSeek
    }

    public override func link() -> String? {
        "https://www.deepseek.com/"
    }

    // MARK: Internal

    override var defaultModels: [String] {
        DeepSeekModel.allCases.map(\.rawValue)
    }

    override var defaultModel: String {
        DeepSeekModel.deepseekFlash.rawValue
    }

    override var observeKeys: [Defaults.Key<String>] {
        [apiKeyKey, supportedModelsKey]
    }

    override var defaultEndpoint: String {
        "https://api.deepseek.com/v1/chat/completions"
    }

    override var remoteModelsEndpoint: String? {
        "https://api.deepseek.com/models"
    }

    override var remoteModelFetchRequiresEndpoint: Bool {
        false
    }

    /// DeepSeek V4 supports reasoning effort, exposing the shared picker and
    /// sending `thinking` and `reasoning_effort` to the API.
    override var supportsReasoningEffort: Bool {
        true
    }

    override func contentStreamTranslate(
        _ text: String,
        from: Language,
        to: Language
    )
        -> AsyncThrowingStream<String, Error> {
        AsyncThrowingStream { continuation in
            guard let url = URL(string: endpoint), url.isValid else {
                continuation.finish(
                    throwing: QueryError(
                        type: .parameter,
                        message: "`\(serviceType().rawValue)` endpoint is invalid"
                    )
                )
                return
            }

            guard !apiKey.isEmpty else {
                continuation.finish(
                    throwing: QueryError(type: .missingSecretKey, message: "API key is empty")
                )
                return
            }

            if let currentTask, !currentTask.isCancelled {
                // A previous request is still running; its timings would otherwise be mixed
                // with the new one in the log.
                logInfo("[DeepSeek] replacing in-flight request before starting a new one")
                currentTask.cancel()
            }

            let logger = DeepSeekStreamLogger(model: model, endpoint: url)
            logInfo(
                "[DeepSeek] query received | textCharacters=\(text.count), "
                    + "from=\(from.rawValue), to=\(to.rawValue), "
                    + "model=\(model), reasoning=\(configuredReasoningEffort.rawValue), "
                    + "customPrompt=\(enableCustomPrompt), apiKeyPresent=\(!apiKey.isEmpty)"
            )

            let task = Task {
                do {
                    let queryType = queryType(text: text, from: from, to: to)
                    let chatQueryParam = ChatQueryParam(
                        text: text,
                        sourceLanguage: from,
                        targetLanguage: to,
                        queryType: queryType,
                        enableSystemPrompt: true
                    )
                    let messages = chatMessageDicts(chatQueryParam)
                    let request = try makeChatRequest(
                        url: url,
                        messages: messages,
                        logger: logger,
                        queryType: queryType
                    )

                    let (asyncBytes, response) = try await URLSession.shared.bytes(for: request)
                    logger.logResponse(response)
                    try await validateResponse(response, bytes: asyncBytes, logger: logger)
                    try await processStreamBytes(
                        asyncBytes, logger: logger, continuation: continuation
                    )
                    logger.logCompletion()
                    continuation.finish()
                } catch is CancellationError {
                    logger.logCancellation()
                    continuation.finish(throwing: CancellationError())
                } catch {
                    logger.logFailure(error)
                    continuation.finish(throwing: error)
                }
            }

            currentTask = task
            continuation.onTermination = { _ in
                task.cancel()
            }
        }
    }

    // MARK: Private

    private var currentTask: Task<(), Never>?

    /// Upper bound for the error body written to the log.
    private static let maximumErrorBodySize = 4 * 1024

    private func makeChatRequest(
        url: URL,
        messages: [ChatMessage],
        logger: DeepSeekStreamLogger,
        queryType: EZQueryTextType
    ) throws
        -> URLRequest {
        let buildStartTime = CFAbsoluteTimeGetCurrent()
        let effort = configuredReasoningEffort
        let requestBody = DeepSeekChatRequest(
            messages: messages.map(DeepSeekChatMessage.init),
            model: model,
            stream: true,
            thinking: .init(type: effort.isEnabled ? "enabled" : "disabled"),
            reasoningEffort: effort.requestValue
        )

        var request = URLRequest(
            url: url, timeoutInterval: AppConstants.llmRequestTimeoutInterval
        )
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(apiKey)", forHTTPHeaderField: "Authorization")
        request.httpBody = try JSONEncoder().encode(requestBody)

        logger.logLocalCost(CFAbsoluteTimeGetCurrent() - buildStartTime, label: "request build")
        logger.logRequestBuilt(
            model: model,
            thinkingType: effort.isEnabled ? "enabled" : "disabled",
            reasoningEffort: effort.requestValue,
            queryType: queryType,
            messages: messages.map { ($0.role.rawValue, $0.content.count) },
            bodyBytes: request.httpBody?.count ?? 0,
            timeout: AppConstants.llmRequestTimeoutInterval
        )
        return request
    }

    /// Reads and logs a bounded slice of the error body, then throws.
    ///
    /// A rate-limited or misconfigured request returns 4xx/5xx with a JSON body that
    /// names the reason (quota exceeded, too many concurrent requests, invalid
    /// parameter). Without it the only symptom visible anywhere is a slow or stuck
    /// query, so the body is worth the extra read.
    private func validateResponse(
        _ response: URLResponse,
        bytes: URLSession.AsyncBytes,
        logger: DeepSeekStreamLogger
    ) async throws {
        guard let httpResponse = response as? HTTPURLResponse else {
            throw QueryError(type: .api, message: "Invalid DeepSeek response")
        }

        guard (200 ... 299).contains(httpResponse.statusCode) else {
            var body = Data()
            for try await byte in bytes {
                guard body.count < Self.maximumErrorBodySize else { break }
                body.append(byte)
            }
            let bodyText = String(decoding: body, as: UTF8.self)
            logger.logHTTPError(
                status: httpResponse.statusCode,
                body: bodyText,
                isTruncated: body.count >= Self.maximumErrorBodySize
            )
            throw QueryError(
                type: .api,
                message: "HTTP \(httpResponse.statusCode)",
                errorDataMessage: bodyText
            )
        }
    }

    private func processStreamBytes(
        _ asyncBytes: URLSession.AsyncBytes,
        logger: DeepSeekStreamLogger,
        continuation: AsyncThrowingStream<String, Error>.Continuation
    ) async throws {
        var dataBuffer = Data()
        var textBuffer = ""
        var didLogFirstByte = false

        for try await byte in asyncBytes {
            try Task.checkCancellation()

            if !didLogFirstByte {
                didLogFirstByte = true
                logger.logFirstByte()
            }

            dataBuffer.append(byte)

            guard byte == 0x0A else {
                continue
            }

            if let text = String(data: dataBuffer, encoding: .utf8) {
                textBuffer.append(text)
                dataBuffer.removeAll()
                processCompleteEvents(
                    from: &textBuffer, logger: logger, continuation: continuation
                )
            } else {
                logError("[DeepSeek] failed to decode a stream line as UTF-8, \(dataBuffer.count) bytes")
                dataBuffer.removeAll()
            }
        }

        if !dataBuffer.isEmpty, let text = String(data: dataBuffer, encoding: .utf8) {
            textBuffer.append(text)
        }
        processCompleteEvents(from: &textBuffer, logger: logger, continuation: continuation)
    }

    private func processCompleteEvents(
        from textBuffer: inout String,
        logger: DeepSeekStreamLogger,
        continuation: AsyncThrowingStream<String, Error>.Continuation
    ) {
        textBuffer = textBuffer.replacingOccurrences(of: "\r\n", with: "\n")
        let eventSeparator = "\n\n"
        guard textBuffer.contains(eventSeparator) else { return }

        let parts = textBuffer.split(separator: eventSeparator, omittingEmptySubsequences: false)
        textBuffer = String(parts.last ?? "")

        for event in parts.dropLast() where !event.isEmpty {
            switch parseSSEEvent(String(event)) {
            case let .content(content):
                logger.logEvent(.content(characters: content.count))
                continuation.yield(content)
            case let .other(event):
                logger.logEvent(event)
            }
        }
    }

    /// Parsing result of one SSE event. Hidden reasoning deltas and empty events are
    /// reported to the logger instead of being silently dropped, so the log can show
    /// whether the provider spent the time on reasoning or on pacing.
    private enum ParsedSSEEvent {
        case content(String)
        case other(DeepSeekStreamLogger.Event)
    }

    private func parseSSEEvent(_ event: String) -> ParsedSSEEvent {
        let dataPrefix = "data:"
        let doneFlag = "[DONE]"
        var dataString = ""

        for line in event.split(separator: "\n") where line.starts(with: dataPrefix) {
            let payload = line.dropFirst(dataPrefix.count).trimmingCharacters(in: .whitespaces)
            if payload == doneFlag {
                return .other(.done)
            }
            dataString += payload
        }

        guard !dataString.isEmpty,
              let data = dataString.data(using: .utf8)
        else {
            // Events without a `data:` line carry only SSE metadata (`: comment`,
            // `event: ping`, `id:`, `retry:`), so they are keep-alives rather than
            // decode failures.
            return .other(.keepAlive)
        }

        guard let chunk = try? JSONDecoder().decode(DeepSeekStreamChunk.self, from: data) else {
            logError("Failed to decode DeepSeek SSE data: \(dataString)")
            return .other(.undecodable(payload: dataString))
        }

        if let reasoning = chunk.choices.first?.delta.reasoningContent, !reasoning.isEmpty {
            return .other(.reasoning(characters: reasoning.count))
        }

        // DeepSeek sends the finish reason in its own trailing chunk with an empty
        // delta, so a non-empty content delta is always handled first.
        if let content = chunk.choices.first?.delta.content, !content.isEmpty {
            return .content(content)
        }

        if let finishReason = chunk.choices.first?.finishReason {
            let usage = chunk.usage.map {
                "promptTokens=\($0.promptTokens), completionTokens=\($0.completionTokens), "
                    + "totalTokens=\($0.totalTokens), "
                    + "reasoningTokens=\($0.completionTokensDetails?.reasoningTokens ?? 0)"
            }
            return .other(.finish(reason: finishReason, usage: usage))
        }

        return .other(.keepAlive)
    }
}

// MARK: - DeepSeekModel

enum DeepSeekModel: String, CaseIterable {
    // Docs: https://api-docs.deepseek.com
    // Pricing: https://api-docs.deepseek.com/quick_start/pricing
    case deepseekFlash = "deepseek-flash"
    case deepseekV4Pro = "deepseek-v4-pro"
}

// MARK: - DeepSeekChatRequest

/// Encodable chat-completions payload for DeepSeek. Mirrors the OpenAI-
/// compatible fields Easydict already uses and adds DeepSeek V4's `thinking`
/// and `reasoning_effort` parameters.
private struct DeepSeekChatRequest: Encodable {
    // MARK: Internal

    let messages: [DeepSeekChatMessage]
    let model: String
    let stream: Bool
    let thinking: DeepSeekThinking
    let reasoningEffort: String?

    // MARK: Private

    private enum CodingKeys: String, CodingKey {
        case messages
        case model
        case stream
        case thinking
        case reasoningEffort = "reasoning_effort"
    }
}

// MARK: - DeepSeekChatMessage

/// Minimal chat message shape accepted by DeepSeek's OpenAI-compatible
/// endpoint, built from Easydict's provider-agnostic prompt messages.
private struct DeepSeekChatMessage: Encodable {
    // MARK: Lifecycle

    init(_ message: ChatMessage) {
        self.role = message.role.rawValue
        self.content = message.content
    }

    // MARK: Internal

    let role: String
    let content: String
}

// MARK: - DeepSeekThinking

/// DeepSeek V4 thinking mode switch. The effort level is encoded separately
/// because the API keeps `thinking.type` and `reasoning_effort` as sibling
/// parameters.
private struct DeepSeekThinking: Encodable {
    let type: String
}

// MARK: - DeepSeekStreamChunk

/// Streaming chat-completions chunk returned by DeepSeek. Only the assistant
/// content delta is used for Easydict's text output, but reasoning deltas,
/// the finish reason and usage are decoded so diagnostic logs can attribute
/// latency to hidden reasoning instead of visible output.
private struct DeepSeekStreamChunk: Decodable {
    struct Choice: Decodable {
        let delta: Delta
        let finishReason: String?

        private enum CodingKeys: String, CodingKey {
            case delta
            case finishReason = "finish_reason"
        }
    }

    struct Delta: Decodable {
        let content: String?
        let reasoningContent: String?

        private enum CodingKeys: String, CodingKey {
            case content
            case reasoningContent = "reasoning_content"
        }
    }

    struct Usage: Decodable {
        struct CompletionTokensDetails: Decodable {
            let reasoningTokens: Int?
        }

        let promptTokens: Int
        let completionTokens: Int
        let totalTokens: Int
        let completionTokensDetails: CompletionTokensDetails?

        private enum CodingKeys: String, CodingKey {
            case promptTokens = "prompt_tokens"
            case completionTokens = "completion_tokens"
            case totalTokens = "total_tokens"
            case completionTokensDetails = "completion_tokens_details"
        }
    }

    let choices: [Choice]
    let usage: Usage?
}
