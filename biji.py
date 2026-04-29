# 激活虚拟环境
source /data/env/bin/activate
source /data/myenv/bin/activate

#后台跑程序

nohup python /data/dev/prd/15min/index_websocket.py > /dev/null 2>&1 &
nohup python /data/dev/prd/15min/ma_macd_jiaocha_kafka.py > /dev/null 2>&1 &
nohup python /data/dev/prd/15min/ma_macd_gongzhen_kafka.py > /dev/null 2>&1 &


tail -f -n 100 /data/dev/prd/15min/logs/ma_macd_calculate.log
tail -f -n 100 /data/dev/prd/15min/logs/ma_macd_jiaocha.log
tail -f -n 100 /data/dev/prd/15min/logs/ma_macd_gongzhen.log

ps aux | grep python
pkill -f "/data/dev/prd/15min/*"
ps aux | grep python

###
