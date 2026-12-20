# Repository Guidelines

## Project Goal and Architecture

Build a production minded resumable HTTP/1.1 artifact server for Linux in stable Rust. Implement HTTP over TCP directly; do not use an HTTP framework or HTTP client library. Keep the request flow familiar: CLI configuration, listener, per-connection handling, parsing, route/conditional/range decisions, then streamed file response. Start small in `src/main.rs`; extract cohesive modules only as real responsibilities grow (around 200–250 lines is a prompt to consider it, not a rule). A separate manually implemented Rust client and deployment files come in later stages.

## Assignment Constraints

Never read a whole artifact into memory or build a whole response in a `Vec`. Bound headers, connections, ranges, and buffers; stream with backpressure. Support GET/HEAD, HTTP/1.1 framing, byte and multipart ranges, strong ETags/If-Range, integrity metadata, safe regular-file access under the configured root, per-connection rate limits, metrics, and graceful draining. Treat atomic artifact replacement and immutable published contents as assumptions. An unconditional Range request cannot identify the prior version, so do not claim it is safe across replacements. No uploads or directory listings. Do not add production dependencies beyond the assignment's permitted set without explaining and checking necessity.

## Incremental Workflow and TDD

Implement one roadmap stage at a time and stop at its boundary until the user says `continue`. For each meaningful behavior, define acceptance criteria, write a few focused tests first, run them to observe RED, implement the smallest solution, then run GREEN, format, test, and Clippy. Never claim unobserved results. Stage 00 may configure the project and verify its build before behavioral tests. Explain new async, OS, HTTP, and Rust ownership concepts when they arise; relate them to the user's synchronous `std::net` server and Node/Go experience. Do not rush ahead or scaffold empty modules.

## Commands and Style

Use `cargo fmt --check`, `cargo test`, `cargo clippy --all-targets -- -D warnings`, and `cargo build --release` as quality gates when applicable. Follow rustfmt, use `snake_case` for functions/modules/variables, `UpperCamelCase` for types, and avoid `unwrap`/`expect` in request paths. Tests should verify observable behavior with isolated filesystem fixtures and ephemeral ports where needed. Put `// TEST:(unit): Description` or `// TEST:(Integration): Description` immediately above each test; keep the description under ten words.

## Security, Deployment, and Git

Treat paths, symlinks, replacement races, malformed framing, and stalled clients as security/resource concerns; canonicalization alone does not solve filesystem races. Measure load tests and report actual evidence, never estimates as results. External deployment, DNS, purchases, and cloud changes require explicit user authorization. Do not commit or push unless explicitly requested; never rewrite history. Do not read, edit, or delete `.env` files. Use concise conventional commit subjects when a commit is requested. Disclose ChatGPT/Codex assistance in the final README as required by the assignment.
