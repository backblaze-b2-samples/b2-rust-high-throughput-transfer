.PHONY: setup offline test demo install
export PREFIX

setup:
	cargo build --locked --release

offline:
	cargo test --locked

test:
	@test -n "$$PREFIX" || { echo 'Set PREFIX to a fresh b2-rust-high-throughput-transfer/<test-name>/ root' >&2; exit 2; }
	@mkdir -p .local
	TRANSFER_TEST_PREFIX="$$PREFIX" cargo test --locked --release --test live live_interrupted_transfers_resume_within_memory_budget -- --ignored --nocapture

demo: setup
	target/release/b2-weight-transfer demo $${PREFIX:+--prefix "$$PREFIX"}

install:
	cargo install --locked --path .
