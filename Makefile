.PHONY: gen build test test-integration up down smoke clip lint samples images-local \
	kind kind-up kind-operators kind-infra kind-images kind-deploy kind-smoke kind-status kind-down

# Image with ffmpeg, used to generate test clips (the Compose build by default).
WORKER_IMAGE ?= shortloop-worker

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
	docker run --rm --entrypoint ffmpeg -u 0 -v "$(CURDIR)/testdata:/out" $(WORKER_IMAGE) -v error \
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
	  docker run --rm --entrypoint ffmpeg -u 0 -v "$(CURDIR)/testdata/samples:/out" $(WORKER_IMAGE) -v error \
	    -f lavfi -i "$$src=size=720x1280:rate=30" -f lavfi -i "sine=frequency=$$((300+i*60)):duration=7" -t 7 \
	    -c:v libx264 -pix_fmt yuv420p -c:a aac -shortest -y /out/sample-$$i.mp4; done

# --- Kubernetes lab: the production manifests on a local three-node kind cluster -----------
# make kind        cluster + operators + in-cluster dependencies + images + app
# make kind-smoke  the end-to-end smoke test through port-forwards
# make kind-down   remove the cluster
KIND_CLUSTER ?= shortloop
STRIMZI_VERSION ?= 1.3.1
KEDA_VERSION ?= 2.21.1
METRICS_SERVER_VERSION ?= 0.9.1
WAIT ?= 600s

kind: kind-up kind-operators kind-infra kind-images kind-deploy

kind-up:
	kind create cluster --name $(KIND_CLUSTER) --config deploy/k8s/local/kind.yaml

kind-operators:   ## Strimzi (Kafka operator), KEDA (event-driven autoscaling), metrics-server (HPA)
	kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
	curl -fsSL https://github.com/strimzi/strimzi-kafka-operator/releases/download/$(STRIMZI_VERSION)/strimzi-cluster-operator-$(STRIMZI_VERSION).yaml \
	  | sed 's/namespace: myproject/namespace: kafka/' | kubectl apply --server-side --force-conflicts -n kafka -f -
	kubectl apply --server-side --force-conflicts -f https://github.com/kedacore/keda/releases/download/v$(KEDA_VERSION)/keda-$(KEDA_VERSION).yaml
	kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v$(METRICS_SERVER_VERSION)/components.yaml
	kubectl -n kube-system get deployment metrics-server -o jsonpath='{.spec.template.spec.containers[0].args}' | grep -q kubelet-insecure-tls \
	  || kubectl -n kube-system patch deployment metrics-server --type=json \
	       -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
	kubectl -n kafka rollout status deployment/strimzi-cluster-operator --timeout=$(WAIT)
	kubectl -n keda wait --for=condition=Available deployment --all --timeout=$(WAIT)

kind-infra:       ## MySQL, Redis, object storage and a Strimzi-managed Kafka cluster with its topics
	kubectl apply -k deploy/k8s/local/infra
	kubectl apply -k deploy/k8s/local/kafka
	kubectl -n infra rollout status statefulset/mysql --timeout=$(WAIT)
	kubectl -n infra rollout status statefulset/redis --timeout=$(WAIT)
	kubectl -n infra rollout status statefulset/objects --timeout=$(WAIT)
	kubectl -n kafka wait kafka/kafka --for=condition=Ready --timeout=$(WAIT)
	kubectl -n kafka wait kafkatopic --all --for=condition=Ready --timeout=$(WAIT)

kind-images:      ## build the images and load them into every kind node (no registry needed)
	docker build --target service -t shortloop-service:dev .
	docker build --target worker -t shortloop-worker:dev .
	kind load docker-image shortloop-service:dev shortloop-worker:dev --name $(KIND_CLUSTER)

kind-deploy:
	kubectl apply -k deploy/k8s/overlays/local
	kubectl -n shortloop wait --for=condition=Available deployment --all --timeout=$(WAIT)

kind-smoke:       ## smoke test through port-forwards to the gateway and object storage
	$(MAKE) clip WORKER_IMAGE=shortloop-worker:dev
	@set -e; \
	kubectl -n shortloop port-forward svc/gateway 18080:8080 >/dev/null 2>&1 & gw=$$!; \
	kubectl -n infra port-forward svc/objects 19000:9000 >/dev/null 2>&1 & ob=$$!; \
	trap 'kill $$gw $$ob 2>/dev/null' EXIT; \
	for i in $$(seq 1 30); do curl -s -o /dev/null 'http://localhost:18080/v1/feed?mode=latest' &&curl -s -o /dev/null http://localhost:19000 && break; sleep 1; done; \
	go run ./cmd/smoke

kind-status:
	kubectl get pods -A -o wide

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)
