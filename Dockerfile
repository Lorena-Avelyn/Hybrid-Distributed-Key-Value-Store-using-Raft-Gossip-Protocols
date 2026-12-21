FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN go build -o /app/node . && go build -o /app/gateway ./gateway

FROM alpine:3.20
WORKDIR /app
COPY --from=build /app .
CMD ["./gateway"]
