# Cross-compile on the build platform; the final VMs are amd64.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o /operator ./cmd

FROM scratch
USER 65532:65532
COPY --from=build /operator /operator
ENTRYPOINT ["/operator"]
