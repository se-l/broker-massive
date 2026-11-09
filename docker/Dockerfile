FROM golang:1.27.3-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o /out/broker-massive ./websocket

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/broker-massive /broker-massive

ENTRYPOINT ["/broker-massive"]