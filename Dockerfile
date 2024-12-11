FROM public.ecr.aws/c7u5t5f2/golang-alpine:latest AS builder
# FROM golang:alpine AS builder

LABEL stage=gobuilder

ENV CGO_ENABLED 0

# RUN sed -i 's/dl-cdn.alpinelinux.org/mirrors.aliyun.com/g' /etc/apk/repositories

RUN apk update --no-cache && apk add --no-cache tzdata git
# ADD .netrc /root/.netrc

WORKDIR /build

COPY . .
RUN go mod tidy
COPY ./etc /app/etc
RUN go build -ldflags="-s -w" -o /app/websocket ./main.go

FROM public.ecr.aws/c7u5t5f2/alpine:latest

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /usr/share/zoneinfo/Asia/Shanghai /usr/share/zoneinfo/Asia/Shanghai
ENV TZ Asia/Shanghai

WORKDIR /app
COPY --from=builder /app/websocket /app/websocket
COPY --from=builder /app/etc /app/etc

CMD ["./websocket", "-f", "etc/ws.yaml"]
