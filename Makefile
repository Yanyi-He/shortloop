.PHONY: gen build test test-integration up down smoke clip lint samples images-local

gen:              ## regenerate Kitex code from the Thrift IDL
	for f in base video interaction feed; do kitex -module github.com/Yanyi-He/shortloop idl/$$f.thrift; done

build:
	go build ./...

test:             ## unit tests with the race detector
	go test -race ./...

test-integration: ## needs `make up` (MySQL on 127.0.0.1:13306)
	go test -race -tags integration -count=1 ./...

up:
	docker compose -f deploy/compose.yaml up -d --build

images-local:     ## fast dev images: cross-compile on the host, package with Dockerfile.prebuilt
	mkdir -p bin/linux
	GOOS=linux GOARCH=$$(go env GOARCH) CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/linux/ ./cmd/...
	docker build -q -f Dockerfile.prebuilt --target service -t shortloop-prebuilt:latest .
	for s in feed gateway streamer video interaction; do docker tag shortloop-prebuilt:latest shortloop-$$s:latest; done
	docker compose -f deploy/compose.yaml up -d --no-build feed gateway streamer video interaction

down:
	docker compose -f deploy/compose.yaml down

clip:             ## synthetic 8 s vertical clip for the smoke test
	mkdir -p testdata
	docker run --rm --entrypoint ffmpeg -u 0 -v "$(CURDIR)/testdata:/out" shortloop-worker -v error \
	  -f lavfi -i testsrc2=duration=8:size=720x1280:rate=30 -f lavfi -i sine=frequency=440:duration=8 \
	  -c:v libx264 -pix_fmt yuv420p -c:a aac -shortest -y /out/clip-vertical.mp4

smoke: clip       ## end-to-end check through the public API
	go run ./cmd/smoke

lint:
	go vet ./...
	@test -z "$$(gofmt -l cmd internal)" || (gofmt -l cmd internal; exit 1)

samples:          ## eight synthetic sample clips for `go run ./cmd/seed`
	mkdir -p testdata/samples
	i=0; for src in testsrc2 mandelbrot life cellauto gradients smptehdbars rgbtestsrc testsrc; do i=$$((i+1)); \
	  docker run --rm --entrypoint ffmpeg -u 0 -v "$(CURDIR)/testdata/samples:/out" shortloop-worker -v error \
	    -f lavfi -i "$$src=size=720x1280:rate=30" -f lavfi -i "sine=frequency=$$((300+i*60)):duration=7" -t 7 \
	    -c:v libx264 -pix_fmt yuv420p -c:a aac -shortest -y /out/sample-$$i.mp4; done
