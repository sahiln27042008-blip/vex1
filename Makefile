.PHONY: verify-all tlc test-race stability bench real-sdks

verify-all: tlc test-race stability bench

tlc:
	cd spec && java -XX:+UseParallelGC -cp "$(TLC_JAR)" tlc2.TLC -config Envelope.cfg -workers auto Envelope.tla

test-race:
	docker run --rm -v $(CURDIR)/core:/src -w /src python:3.11-alpine sh -c "apk add --no-cache go gcc musl-dev >/dev/null && go test -v -race ./..."

stability:
	python spec/swarm_stability.py

bench:
	python bench/wiretrap_compat_test.py
	python bench/swarm_storm_test.py
	python bench/partition_attestation_test.py
	python bench/k8s_non_damage_bench.py

real-sdks:
	python bench/real_sdks/run_real_sdks.py
