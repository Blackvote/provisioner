FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go .
RUN CGO_ENABLED=0 go build -o /provisioner .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /provisioner /provisioner
ENTRYPOINT ["/provisioner"]
