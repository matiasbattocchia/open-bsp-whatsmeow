# The build stage runs on the builder's own platform and cross-compiles for the target's,
# so an arm64 image builds as fast as an amd64 one, with no emulation.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o /bridge .

FROM gcr.io/distroless/static-debian12
COPY --from=build /bridge /bridge
EXPOSE 8081
ENTRYPOINT ["/bridge"]
