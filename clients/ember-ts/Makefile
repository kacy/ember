.PHONY: proto-gen build test clean

proto-gen:
	mkdir -p proto/ember/v1
	cp ../../proto/ember/v1/ember.proto proto/ember/v1/ember.proto

build:
	npm run build

test:
	npm test

clean:
	rm -rf dist node_modules
