"""길드 운영 정책 값 — 웹 대시보드(main.py)와 업로드 스크립트(upload_to_dynamodb.py)가 함께 쓴다.

커트라인을 바꿀 때는 이 값 하나만 고친다.
(mcp/ 파이프라인은 독립 패키지라 mcp/naby_mcp/config.py 의 CUTOFF_SCORE 를 같은 값으로 맞춘다)
"""

# 주간 지하수로 커트라인. 이 점수 미만(0점 포함)이면 그 주차가 벌금 부과 대상(pending)이 된다.
CUTOFF_SCORE = 55_000
