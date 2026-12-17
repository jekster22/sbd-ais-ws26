FROM golang:1.27-alpine AS build
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/ordersystem

FROM alpine:3.22
WORKDIR /app
COPY --from=build /app/ordersystem /app/ordersystem

EXPOSE 3000
CMD ["/app/ordersystem"]
