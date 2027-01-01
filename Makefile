.DEFAULT_GOAL := help
.PHONY: help setup build test
export PATH := $(CURDIR)/node_modules/.bin:$(PATH)

help:
	@printf '%s\n' \
	  'make build    Compile the PureScript library and tests' \
	  'make test     Run the Protobuf, UDP and Merkle TCP tests on Bun'

setup:
	bun install --frozen-lockfile

build: setup
	bun node_modules/.bin/spago build --pedantic-packages

test: build
	mkdir -p .build
	protoc --fatal_warnings --encode=cluster.v1.SyncHeader cluster.proto < test/sync-header.textproto > .build/sync-header.bin
	protoc --fatal_warnings --encode=cluster.v1.SyncBranches cluster.proto < test/sync-branches.textproto > .build/sync-branches.bin
	protoc --fatal_warnings --encode=cluster.v1.SyncBatch cluster.proto < test/sync-batch.textproto > .build/sync-batch.bin
	protoc --fatal_warnings --encode=cluster.v1.Heartbeat cluster.proto < test/heartbeat.textproto > .build/heartbeat.bin
	protoc --fatal_warnings --encode=cluster.v1.Heartbeat cluster.proto < test/root-ack.textproto > .build/root-ack.bin
	bun node_modules/.bin/purs-backend-es build --int-tags
	@set -e; for dir in output output-es; do \
	  bun -e 'await (await import("./'$$dir'/Test.Cluster/index.js")).verify(await Bun.file(".build/sync-header.bin").bytes())(await Bun.file(".build/sync-batch.bin").bytes())(await Bun.file(".build/heartbeat.bin").bytes())(await Bun.file(".build/sync-branches.bin").bytes())(await Bun.file(".build/root-ack.bin").bytes())()'; \
	done
