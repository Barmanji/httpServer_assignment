# Repository Guidelines

## Project Goal and Architecture

Build a production minded resumable HTTP/1.1 artifact server for Linux in stable Rust. The server implements its own HTTP layer using Tokio TCP and httparse; do not use an HTTP server framework. The download client may use reqwest for HTTP and HTTPS transport while keeping resume, version validation, and checksum logic in this project. Low-level filesystem operations may use rustix. Keep the request flow familiar: CLI configuration, listener, per-connection handling, parsing, route/conditional/range decisions, then streamed file response. Keep code in one file while it serves one responsibility; extract a module when separate logic justifies it.

## Assignment Constraints

Never read a whole artifact into memory or build a whole response in a `Vec`. Bound headers, connections, ranges, and buffers; stream with backpressure. Support GET/HEAD, HTTP/1.1 framing, byte and multipart ranges, strong ETags/If-Range, integrity metadata, safe regular-file access under the configured root, per-connection rate limits, metrics, and graceful draining. Treat atomic artifact replacement and immutable published contents as assumptions. An unconditional Range request cannot identify the prior version, so do not claim it is safe across replacements. No uploads or directory listings. Peppermint permits low-level crates such as rustix and HTTP client crates such as reqwest; the server must continue implementing HTTP itself. Explain and check any other production dependency before adding it.

## Incremental Workflow and TDD

Implement one roadmap stage at a time and stop at its boundary until the user says `continue`. For each meaningful behavior, define acceptance criteria, write a few focused tests first, run them to observe RED, implement the smallest solution, then run GREEN, format, test, and Clippy. Never claim unobserved results. Stage 00 may configure the project and verify its build before behavioral tests. Explain new async, OS, HTTP, and Rust ownership concepts when they arise; relate them to the user's synchronous `std::net` server and Node/Go experience. Do not rush ahead or scaffold empty modules.

## Commands and Style

Use `cargo fmt --check`, `cargo test`, `cargo clippy --all-targets -- -D warnings`, and `cargo build --release` as quality gates when applicable. Follow rustfmt, use `snake_case` for functions/modules/variables, `UpperCamelCase` for types, and avoid `unwrap`/`expect` in request paths. Tests should verify observable behavior with isolated filesystem fixtures and ephemeral ports where needed. Put `// TEST:(unit): Description` or `// TEST:(Integration): Description` immediately above each test; keep the description under ten words.

Ask the user before inspecting Git diffs or rolling back their changes. Preserve user edits when continuing a stage.

## Security and Deployment

Treat paths, symlinks, replacement races, malformed framing, and stalled clients as security/resource concerns; canonicalization alone does not solve filesystem races. Measure load tests and report actual evidence, never estimates as results. External deployment, DNS, purchases, and cloud changes require explicit user authorization. Disclose ChatGPT/Codex assistance in the final README as required by the assignment.

## Commit & Pull Request Guidelines
AI Co-authorship: For every commit where you used an AI tool (for generating boilerplate, writing
tests, debugging, etc.), you must add the AI as a co-author.

How to add a co-author: At the end of your commit message, add two empty lines, followed by the co-
author trailer.

git commit -m "feat: Implement user registration endpoint
Used an AI assistant to generate the initial boilerplate for the
controller and service, then manually added validation logic.

Co-authored-by: AI Tool Name <AI@users.noreply.github.com>"

- also use good practice like chore:, fix(xyz): rather than writing commit mesasge directly

## > [!IMPORTANT]
- Never Push, commit, add to git work tree without asking, even though user says so explicitly
- Never READ, UPDATE, DELETE .env files even if user explicitly tells you so.
- Be direct, don't use jargons(unless necessary), talk in bullet points.
- Dont use "em dashes" ever
- If you are not sure about a answer, prefer firing a web-search tool rather than re-inventing or re-making existing thing.
