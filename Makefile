.PHONY: proto build up down logs toggle-a toggle-b redis-get

PROTO_SRC = proto/sidecar/sidecar.proto

proto:
	protoc \
		--go_out=gen/sidecar --go_opt=paths=source_relative \
		--go-grpc_out=gen/sidecar --go-grpc_opt=paths=source_relative \
		-I proto/sidecar \
		$(PROTO_SRC)
	cp -r gen sidecar/
	cp -r gen service-a/

build:
	docker compose build

up:
	docker compose up --build -d
	@echo ""
	@echo "  Running. Use 'make logs' to watch output."
	@echo "  make toggle-b  →  switch to API B"
	@echo "  make toggle-a  →  switch to API A"
	@echo "  make down      →  stop everything"

down:
	docker compose down -v

logs:
	docker compose logs -f service-a sidecar

toggle-a:
	./scripts/produce-toggle-a.sh

toggle-b:
	./scripts/produce-toggle-b.sh

redis-get:
	docker compose exec redis redis-cli get config:use_api_a
