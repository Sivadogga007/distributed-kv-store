.PHONY: all build test bench clean
all: build
build:
	@mkdir -p build && cd build && cmake .. -DCMAKE_BUILD_TYPE=Release >/dev/null && $(MAKE) -j4
test: build
	@cd build && ctest --output-on-failure
bench: build
	@./build/bench_net || true
	@./build/bench_consensus || true
	@./build/bench_write_amplification || true
clean:
	@rm -rf build
