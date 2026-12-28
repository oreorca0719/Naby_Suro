"""이미 업로드한 주차에서 한 명을 벌금 대상(pending)으로 추가하는 일회성 도구.

사용법 (Naby_Suro 폴더에서):
    python add_fine_week.py 20261223 진쓰어게인

- 해당 주차·닉네임 레코드의 pending_weeks 에 그 주차를 추가한다.
- 이미 추가돼 있거나, 그 주차 벌금을 이미 납부 처리했거나, 예외 처리한 경우는 건너뛴다.
- 다른 회원·다른 주차는 건드리지 않는다.
"""
import sys
import unicodedata

import boto3
from boto3.dynamodb.conditions import Key

TABLE_NAME = "maple_guild"
AWS_REGION = "ap-northeast-1"


def main(week: str, name: str) -> None:
    name = unicodedata.normalize("NFC", name.strip())
    table = boto3.resource("dynamodb", region_name=AWS_REGION).Table(TABLE_NAME)
    items = table.query(KeyConditionExpression=Key("week").eq(week) & Key("rank").gt(0)).get("Items", [])
    hits = [i for i in items if unicodedata.normalize("NFC", i.get("name", "")) == name]
    if not hits:
        print(f"[중단] {week} 주차에 '{name}' 기록이 없습니다.")
        return
    item = hits[0]
    pending = list(item.get("pending_weeks") or [])
    print(f"대상: {week} {item['rank']}위 {item['name']} {int(item['score']):,}점 / 현재 미해결 {pending}")

    if week in pending:
        print("[건너뜀] 이미 벌금 대상으로 들어가 있습니다.")
        return
    if item.get("last_fine_week") == week:
        print("[건너뜀] 이 주차 벌금을 이미 납부 처리했습니다.")
        return
    if week in set(item.get("fine_exempt_weeks") or []):
        print("[건너뜀] 이 주차는 예외(면제) 처리돼 있습니다.")
        return

    table.update_item(
        Key={"week": week, "rank": int(item["rank"])},
        UpdateExpression="SET pending_weeks = :p",
        ExpressionAttributeValues={":p": pending + [week]},
    )
    print(f"완료! {item['name']} → {week} 주차 벌금 대상 추가 (미해결 {pending + [week]})")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("사용법: python add_fine_week.py <주차키 YYYYMMDD> <닉네임>")
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])
