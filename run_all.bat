@echo off
title E-Commerce RabbitMQ Project Runner
echo ==========================================================
echo       KHOI DONG HE THONG VI DICH VU E-COMMERCE (RABBITMQ)
echo ==========================================================
echo.

:: Buoc 1: Kiem tra docker co dang chay khong
echo [1/3] Kiem tra trang thai RabbitMQ Broker...
docker ps --filter "name=rabbitmq-practice" --format "{{.Names}}" > temp.txt
set /p containerName=<temp.txt
del temp.txt

if "%containerName%"=="rabbitmq-practice" (
    echo    - RabbitMQ Container dang chay san. Tiep tuc...
) else (
    echo    - RabbitMQ dang TAT. Dang tu dong khoi chay container qua Docker...
    docker start rabbitmq-practice 2>nul
    if errorlevel 1 (
        echo    - Container chua ton tai. Dang tao moi va chay...
        docker run -d --name rabbitmq-practice -p 5672:5672 -p 15672:15672 rabbitmq:3-management
    )
)

echo.
echo [2/3] Dang chuan bi khoi dong cac Dịch vụ (Microservices)...
echo    - Vui long cho 3 giay de ket noi RabbitMQ on dinh...
timeout /t 3 >nul

:: Buoc 2: Bat store Web API & Dashboard
echo [3/3] Dang khoi dong cac cua so vi dich vu...

:: Khoi chay Web API Store & SSE Hub
start cmd /k "title [Publisher] Order API Store & npm run start:store"

:: Cho API khoi chay truoc de tu dong setup Topology truoc
timeout /t 2 >nul

:: Khoi chay Inventory Worker
start cmd /k "title [Worker] Inventory Service & npm run start:inventory"

:: Khoi chay Notification Worker
start cmd /k "title [Worker] Notification Service & npm run start:notification"

echo.
echo ==========================================================
echo    DA KHOI CHAY THANH CONG CAC CUA SO DIEN BIEN!
echo    - Hay mo trinh duyet truy cap: http://localhost:3000
echo    - Cac terminal con lai se ghi logs truc quan realtime.
echo ==========================================================
pause
