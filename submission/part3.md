# Part 3: Prompt preparation document

## 3.1.1 Repository Context (200-300 words)
So from reading the repo, this is clearly a Python asyncio Kafka client. The two main things used are `AIOKafkaProducer` and `AIOKafkaConsumer`, and the README shows the normal async flow where it start it, use it, then stop it. It feels like a typical async network library in that sense. The dependency list is short (`async-timeout`, `packaging`, `typing_extensions`), so most of the Kafka logic is actually here in the code, not offloaded to some big framework. On the consumer side there are public methods for seek/offset control, and they sit on top of the internal fetcher and subscription state. That separation is easy to follow when skimming the code.
The target users are Python devs doing stream processing, event services, or data pipelines who want Kafka but still want a non-blocking API.
The domain is classic Kafka thing: topics, partitions, offsets, consumer groups.
The docs keep coming back to offset handling as a thing, which matches how Kafka consumers behave in real life.

## 3.1.2 Pull Request Description (200-300 words)
This PR adds `seek_to_beginning` and `seek_to_end` on the consumer. The need is basically that people want to jump to earliest or latest offsets, and doing it by hand means fetch offsets then `seek` per partition. That is pretty easy to mess up, especially if partitions are getting assigned/unassigned during rebalances. The new methods reuse the existing offset reset logic and add guardrails only accept `TopicPartition` and verify the partitions are assigned and if pass nothing it will work on all assigned partitions. The tests show what happens for good cases and error cases (bad input, unassigned partitions) so the contract is clear. The docs already mention these APIs in the offset management section so this change just makes the docs true in code. It is a small API change but it saves boilerplate and makes the consumer safer to use.

## 3.1.3 Acceptance Criteria (Minimum 5)
- OK: No partitions passed -> seek all assigned partitions to earliest offsets.
- OK: No partitions passed -> seek all assigned partitions to latest offsets.
- OK: If any provided partition is not assigned it raises `IllegalStateError`.
- OK: If any provided item is not a `TopicPartition` it raises `TypeError`.
- OK: After `seek_to_beginning`, next `getone` gives the first available record for that partition.
- OK: After `seek_to_end`, `getone` blocks until new records arrive.

## 3.1.4 Edge Cases (Minimum 3)
- Consumer has no assigned partitions when method is called (should fail fast).
- Mixed valid and invalid partitions in the same call (error, no partial seek).
- Consumer group rebalance happens while waiting for reset (method should not hang).

## 3.1.5 Initial Prompt (300-500 words)
working in the aiokafka repo (asyncio Kafka client). Add two public consumer APIs: `seek_to_beginning` and `seek_to_end` on `AIOKafkaConsumer` so users can jump to earliest/latest offsets without doing offset math by hand. Keep it aligned with the prev architecture the consumer already used fetcher and subscription state for offsets so it will reuse that offset reset path and do not invent new protocol logic. The docs also mention these APIs, so the goal is to make the code match the docs and keep it safe for real-world use.

Acceptance criteria:
- When no partitions are provided, `seek_to_beginning` seeks all assigned partitions to the earliest offsets.
- When no partitions are provided, `seek_to_end` seeks all assigned partitions to the latest offsets.
- If any provided partition is not assigned, raise `IllegalStateError`.
- If any provided item is not a `TopicPartition`, raise `TypeError`.
- After `seek_to_beginning`, a `getone` call returns the first available record for that partition.
- After `seek_to_end`, a `getone` call waits until new messages arrive.

Edge cases to handle:
- No partitions are assigned (fail fast, do not silently do nothing).
- Mixed valid and invalid partitions in the same call (do not partially seek).
- Rebalance/unassign during the wait (do not hang; respect the unassign future).

Implementation notes:
- Add the two async methods to `AIOKafkaConsumer`.
- Validate input types and assignment before requesting offset resets.
- Use the fetcher reset request and wait with a timeout like the rest of the consumer.
- After waiting, check coordinator errors to surface any failure.

Testing requirements:
- Add tests for both methods with and without explicit partitions.
- Include tests for TypeError and IllegalStateError paths.
- Verify position changes and the "block until new data" behavior for seek to end.

Follow the existing consumer test style and keep the change focused.
