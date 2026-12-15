# 13-inventory-detail: open topic detail from Topics (d) and broker detail
# from Overview (d), showing configs, sample time, and metadata.
Output "tests/e2e/screenshots/13-inventory-detail.gif"
Set Shell "bash"
Set FontSize 16
Set Padding 12
Set Width 1200
Set Height 700
Type "./bin/streampulse --brokers localhost:9093"
Enter
Sleep 6s
Type "2"
Sleep 2s
Type "/"
Sleep 1s
Type "orders"
Enter
Sleep 2s
Type "d"
Sleep 2s
Escape
Sleep 1s
Type "1"
Sleep 2s
Type "d"
Sleep 2s
Escape
