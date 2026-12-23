Asks a model for one answer to one prompt, as text or as JSON of a form you give. The model has no tools and sees nothing but the prompt. Use it inside a program or an automation to write, summarize or judge one thing at a time.

**Arguments**

```json
{
  "demand": {"iq": 40},
  "system": "You write short, plain sentences.",
  "prompt": "Summarize this message in one sentence: …",
  "output_schema": {
    "type": "object",
    "properties": {"summary": {"type": "string"}},
    "required": ["summary"],
    "additionalProperties": false
  },
  "max_output_tokens": 300,
  "max_cost_usd": 0.02
}
```

- `demand` says how hard the job is, and AI Model Routing chooses the model by it. `iq` (0 to 100) is about reasoning: about 30 for simple rewriting, 50 for ordinary work, 70 and more for hard questions. The optional `eq` is about tone and judgment in texts for people. You can't name a model.
- `prompt` is the whole request. Put everything into it that the model needs to know. `system` is optional.
- `output_schema` is optional: a JSON Schema of at most 16 KiB. With it, the answer is JSON of that form.
- `max_output_tokens` and `max_cost_usd` are required. A call that could cost more is refused before anything is sent.

**Result**

```json
{
  "json": {"summary": "The build fails since this morning, and nobody has looked at it."},
  "model": {"provider": "provider", "model": "model"},
  "usage": {"input_tokens": 85, "output_tokens": 24},
  "cost_usd": 0.0003
}
```

- With `output_schema` the answer is in `json`, without it in `text`. There is never both.
- `cost_usd` is the price per token of the call. On a subscription nothing is charged for it.

**Refusals:** `no_route` means that no model fits the demand, `output_invalid` that the answer didn't match your schema. Each refusal says in `detail` what it cost: `no_spend`, `cost_usd`, or `cost_unknown` when that can't be known. If the chat holds private content, the call may wait for the person's approval first.
