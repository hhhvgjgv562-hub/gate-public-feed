Gate公开行情云端采集器（无任何交易账户授权）
1. 新建一个独立GitHub仓库，建议名称 gate-public-feed，勿在原研究仓库部署。公开仓库只含公共行情及代码；如选择私有仓库，先核对Actions分钟配额及费用上限。
2. 解压文件，按原目录上传 collect.py、test_collect.py、.github/workflows/gate.yml 至默认分支；Actions需要允许该仓库的工作流写入内容。可先运行 python3 -m unittest test_collect.py。
3. 在 Actions 页面选 Gate public market feed → Run workflow，查看实际日志和 data/latest.json。每次运行最多10个公开行情请求，首版仅手动运行，未启用定时以避免未经验收产生费用；真实云端成功后再决定是否启用10分钟或更短周期，定时可能延迟或跳过。私有仓库可能消耗付费分钟；不要未经确认开启付费。
4. 只有实际成功且时标满足原监控新鲜度规则才可使用。读数据时重新计算当前时间与 source_time 的差，不使用采集时 fresh_at_capture 替代读取时效；无原始回执、过期、失败、部分覆盖均不通过。GitHub Actions不是实时逐笔连续流，原盘口/成交覆盖缺口依然要单列。
5. 将专用仓库的链接（不是token、密钥）发给ChatGPT；授权范围只读该仓库的公开行情快照及必要原始运行证据，再进行前台实测、监控接入及后台验收。
不提交账户、钱包、仓位、密码、API Key或Secret。代码只读Gate公开接口。原始JSON放在短期Actions artifact，latest.json含校验后的摘要和全部已收小时及日线、最近32根15分钟线。实际网络及后台调度尚未验证。
