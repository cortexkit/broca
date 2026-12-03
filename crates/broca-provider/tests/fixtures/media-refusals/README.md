These error bodies were captured from live serving routes on 2 December 2026.

| Fixture | Route | Transport status |
|---|---|---|
| `anthropic-count.json` | Claude Haiku 5.5, subscription Messages, 601 images | HTTP 400 |
| `anthropic-bytes.json` | Claude Haiku 5.5, subscription Messages, over the request size | HTTP 413 |
| `openai-chat-count.json` | GPT-6 Luna, Chat Completions, 1501 images | HTTP 400 |
| `openai-responses-count.sse` | GPT-6 Luna, Responses, 1501 images | HTTP 200 |

The SSE excerpt keeps the two error events. The Anthropic request id and the
OpenAI response id are omitted; the remaining bodies are unchanged.
