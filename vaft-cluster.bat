@echo off
chcp 65001 >nul
cd /d "%~dp0"

if not "%~1"=="" goto :cli

:menu
cls
echo ============================================================
echo          VAFT CLUSTER CONTROLLER (5-NODE / 31-NODE)
echo ============================================================
echo   [1] Bat che do 5 NODE  (Local 1 may: node1..node5)
echo   [2] Bat che do 31 NODE - MAY 1 (172.16.1.200: node1..16)
echo   [3] Bat che do 31 NODE - MAY 2 (172.16.1.183: node17..31)
echo   [4] Build lai Docker Image (vaft-node:latest)
echo   [5] Tat toan bo cum (Down 5-node & 31-node)
echo   [0] Thoat
echo ============================================================
set /p choice="Chon chuc nang (0-5): "

if "%choice%"=="1" goto :start5
if "%choice%"=="2" goto :start31_host1
if "%choice%"=="3" goto :start31_host2
if "%choice%"=="4" goto :build
if "%choice%"=="5" goto :stopall
if "%choice%"=="0" exit /b 0
goto :menu

:cli
if /i "%~1"=="5" goto :start5
if /i "%~1"=="host1" goto :start31_host1
if /i "%~1"=="host2" goto :start31_host2
if /i "%~1"=="build" goto :build
if /i "%~1"=="stop" goto :stopall
echo Dung: vaft-cluster.bat [5 ^| host1 ^| host2 ^| build ^| stop]
exit /b 1

:stop_silent
docker compose -f docker-compose.yml down >nul 2>&1
docker compose -f docker-compose.31nodes.yml --profile host1 --profile host2 down >nul 2>&1
exit /b 0

:start5
echo [INFO] Dang tat cum cu va chuyen sang cau hinh 5 NODE...
call :stop_silent
copy /Y "src\main\resources\cluster-5.yaml" "src\main\resources\cluster.yaml" >nul
docker compose -f docker-compose.yml up -d
echo [DONE] Da bat 5 NODE (node1..node5, Admin ports 8001..8005).
if "%~1"=="" pause & goto :menu
exit /b 0

:start31_host1
echo [INFO] Dang tat cum cu va chuyen sang 31 NODE - HOST 1 (172.16.1.200: node1..16)...
call :stop_silent
copy /Y "src\main\resources\cluster-31.yaml" "src\main\resources\cluster.yaml" >nul
docker compose -f docker-compose.31nodes.yml --profile host1 up -d
echo [DONE] Da bat HOST 1 (node1..node16, Admin ports 8001..8016).
if "%~1"=="" pause & goto :menu
exit /b 0

:start31_host2
echo [INFO] Dang tat cum cu va chuyen sang 31 NODE - HOST 2 (172.16.1.183: node17..31)...
call :stop_silent
copy /Y "src\main\resources\cluster-31.yaml" "src\main\resources\cluster.yaml" >nul
docker compose -f docker-compose.31nodes.yml --profile host2 up -d
echo [DONE] Da bat HOST 2 (node17..node31, Admin ports 8017..8031).
if "%~1"=="" pause & goto :menu
exit /b 0

:build
echo [INFO] Dang build Docker image vaft-node:latest...
docker compose -f docker-compose.yml build node1
echo [DONE] Build hoan tat!
if "%~1"=="" pause & goto :menu
exit /b 0

:stopall
echo [INFO] Dang tat toan bo containers VAFT...
call :stop_silent
echo [DONE] Da tat toan bo cum.
if "%~1"=="" pause & goto :menu
exit /b 0
