# Đề tài 14: Hệ thống xử lý video bất đồng bộ (RabbitMQ)

## Kiến trúc hệ thống
`Client -> Media API -> RabbitMQ -> Media Worker -> File Storage` (+ `SQLite Database`)

## Danh sách API
- `POST /videos`: Upload video
- `POST /videos/{id}/jobs`: Tạo job xử lý nền
- `GET /videos`: Danh sách video
- `GET /videos/{id}': Chi tiết video và danh sách job
- `GET /jobs/{id}`: Trạng thái và kết quả đầu ra của job

## Hướng dẫn chạy hệ thống
1. Mở Docker Desktop, sau đó chạy lệnh: `docker-compose up --build -d`
2. Truy cập giao diện kiểm thử: `http://localhost:3000`
3. Trang quản trị RabbitMQ: `http://localhost:15672` (`guest` / `guest`)
