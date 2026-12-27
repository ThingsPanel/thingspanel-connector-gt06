FROM golang:1.25.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags="-s -w" -o /out/gt06 .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/gt06 /usr/local/bin/gt06
USER 10001:10001
EXPOSE 9001 9002
ENTRYPOINT ["/usr/local/bin/gt06"]
