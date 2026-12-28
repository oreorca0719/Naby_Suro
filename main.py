from fastapi import FastAPI, HTTPException, Cookie, Response, Body, Depends
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, RedirectResponse
from collections import defaultdict
from datetime import datetime, timedelta, timezone

# ── 시간대 ──────────────────────────────────────────────────────
KST = timezone(timedelta(hours=9))


def _kst_now_iso() -> str:
    """벌금 관리 작업 감사 로그에 쓰는 ISO 8601 timestamp (KST)."""
    return datetime.now(KST).isoformat(timespec="seconds")
import asyncio
import statistics
import hashlib
import hmac
import time
import unicodedata
import boto3
import httpx
import os

from guild_config import CUTOFF_SCORE as DEFAULT_CUTOFF


def _load_env_file(path: str = ".env") -> None:
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_env_file()

app = FastAPI()

# ── DynamoDB 설정 ──────────────────────────────────────────────────
TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "maple_guild")
AWS_REGION  = os.environ.get("AWS_REGION", "ap-northeast-1")

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
table    = dynamodb.Table(TABLE_NAME)

# 간부 메모 — 수로 통계 scan 에 섞이지 않도록 물리적으로 분리된 테이블
MEMO_TABLE_NAME = os.environ.get("MEMO_TABLE", "maple_guild_memo")
memo_table = dynamodb.Table(MEMO_TABLE_NAME)
MEMO_PK = "MEMO"
MEMO_MAX_LEN = 500
MEMO_LIST_LIMIT = 200
MEMO_MAX_REVISIONS = 20      # 메모당 보관할 과거 판 수
# 대기자 명단 — 같은 테이블의 다른 파티션. 메모 목록과 섞이지 않는다.
WAIT_PK = "WAITLIST"
WAIT_CMD = "@대기자"
WAIT_MAX = 200

# ── Nexon Open API 설정 ───────────────────────────────────────────
NEXON_API_KEY = os.environ.get("NEXON_API_KEY", "")
NEXON_BASE    = "https://open.api.nexon.com/maplestory/v1"
PROFILE_TTL   = 600  # 프로필 캐시 10분

_ocid_cache: dict[str, str] = {}
_profile_cache: dict[str, tuple[float, dict]] = {}

# ── 응답 캐시 (F5 난타/트래픽 폭주 방어) ───────────────────────────
# 무거운 DynamoDB scan 결과를 짧게 캐싱. 데이터 변경 시 즉시 무효화.
RESPONSE_CACHE_TTL = 60  # 초
_response_cache: dict[str, tuple[float, object]] = {}


def _cache_get(key: str):
    entry = _response_cache.get(key)
    if entry and time.time() < entry[0]:
        return entry[1]
    return None


def _cache_set(key: str, value):
    _response_cache[key] = (time.time() + RESPONSE_CACHE_TTL, value)


def _cache_clear():
    """데이터 변경 시 전체 응답 캐시 무효화 (벌금/스펙다운/baseline 등)"""
    _response_cache.clear()

# ── 관리자 인증 설정 ───────────────────────────────────────────────
# 관리자 닉네임 화이트리스트 (아이디로 사용)
ADMIN_NAMES = {"볼땡글", "NAVYSEAL", "멜빵군", "바가", "외칼", "코료룽"}
# 열람 전용 계정. 관리자 페이지를 볼 수는 있으나 어떤 변경도 할 수 없다.
# (벌금 처리·탈퇴·스펙다운 인정·닉네임 변경·무기 마크 갱신 전부 차단)
VIEWER_NAMES = {"작당모의"}
ALL_LOGIN_NAMES = ADMIN_NAMES | VIEWER_NAMES

# 비밀번호는 평문 미저장. SHA-256(salt + password) 해시만 코드에 보관.
_PW_SALT = "naby_suro_2026_salt"
_PW_HASH = "3d3815fcafd5e08b806cb7a33bee30d7f0f3339d77b41a67aa254b285fb6b5ba"
# 열람 전용 계정 비밀번호는 코드에 두지 않는다. 저장소가 공개라 해시를 넣어도
# 솔트가 함께 노출돼 짧은 비밀번호는 사실상 평문이 되기 때문이다.
# 운영 환경변수 VIEWER_PASSWORD 로 주입하며, 미설정 시 로그인 자체가 막힌다.
_VIEWER_PASSWORD = os.environ.get("VIEWER_PASSWORD", "")
# 세션 토큰 서명 키 (환경변수 우선, 없으면 해시 재사용)
SESSION_SECRET = os.environ.get("SESSION_SECRET", _PW_HASH)
SESSION_COOKIE = "naby_admin"
SESSION_MAX_AGE = 86400  # 1일
# 운영(HTTPS)은 secure 쿠키, 로컬 HTTP 테스트는 COOKIE_SECURE=false 로 비활성
COOKIE_SECURE = os.environ.get("COOKIE_SECURE", "true").lower() not in ("false", "0", "no")


def _check_password(pw: str, username: str = "") -> bool:
    # 한글 정규화: 직접 타이핑(NFD)과 복붙(NFC) 입력을 동일하게 처리
    pw = unicodedata.normalize("NFC", pw or "")
    if username in VIEWER_NAMES:
        if not _VIEWER_PASSWORD:
            return False               # 환경변수 미설정이면 로그인 불가
        expected = unicodedata.normalize("NFC", _VIEWER_PASSWORD)
        return hmac.compare_digest(pw, expected)
    h = hashlib.sha256((_PW_SALT + pw).encode("utf-8")).hexdigest()
    return hmac.compare_digest(h, _PW_HASH)


def _make_session_token(username: str) -> str:
    import urllib.parse
    msg = f"admin:{username}".encode("utf-8")
    sig = hmac.new(SESSION_SECRET.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    # 쿠키 value는 ASCII만 허용 → 한글 username은 URL 인코딩
    return f"{urllib.parse.quote(username)}:{sig}"


def _verify_session(cookie_val: str | None) -> str | None:
    """유효하면 관리자 닉네임 반환, 아니면 None"""
    import urllib.parse
    if not cookie_val or ":" not in cookie_val:
        return None
    enc_username, sig = cookie_val.rsplit(":", 1)
    username = unicodedata.normalize("NFC", urllib.parse.unquote(enc_username))
    if username not in ALL_LOGIN_NAMES:
        return None
    expected = _make_session_token(username).rsplit(":", 1)[1]
    return username if hmac.compare_digest(sig, expected) else None


def is_admin(naby_admin: str = Cookie(None)) -> bool:
    return _verify_session(naby_admin) is not None


def require_editor(naby_admin: str = Cookie(None)) -> str:
    """변경 작업용. 열람 전용 계정은 여기서 막힌다.

    화면에서 버튼을 숨기더라도 API 를 직접 호출하면 그만이므로,
    실제 차단은 반드시 서버에서 한다.
    """
    username = _verify_session(naby_admin)
    if username is None:
        raise HTTPException(status_code=401, detail="관리자 로그인이 필요합니다.")
    if username in VIEWER_NAMES:
        raise HTTPException(
            status_code=403,
            detail="열람 전용 계정입니다. 조회만 가능하며 변경 작업은 할 수 없습니다.",
        )
    return username


def require_admin(naby_admin: str = Cookie(None)) -> str:
    username = _verify_session(naby_admin)
    if username is None:
        raise HTTPException(status_code=401, detail="관리자 로그인이 필요합니다.")
    return username



def add_display_ranks(rows: list[dict]) -> list[dict]:
    """점수 기준 표시용 등수를 매긴다. 동점은 같은 등수(1, 2, 2, 4 …).

    DB 의 rank 는 정렬키라 반드시 고유해야 하므로 동점을 표현할 수 없다.
    화면·엑셀에 보이는 등수는 이 display_rank 를 쓴다.
    0점(미참)은 등수를 매기지 않고 None 으로 둔다.
    """
    scored = sorted([r for r in rows if int(r.get("score") or 0) > 0],
                    key=lambda r: -int(r["score"]))
    prev_score = None
    prev_rank = 0
    for idx, r in enumerate(scored, 1):
        sc = int(r["score"])
        if sc == prev_score:
            r["display_rank"] = prev_rank      # 앞사람과 동점 → 같은 등수
        else:
            r["display_rank"] = idx            # 자기 앞 인원수 + 1
            prev_rank = idx
        prev_score = sc
    for r in rows:
        r.setdefault("display_rank", None)
    return rows


def get_latest_week() -> str:
    """메타 아이템에서 최신 주차 조회"""
    resp = table.get_item(Key={"week": "METADATA", "rank": 0})
    item = resp.get("Item")
    if not item:
        raise HTTPException(status_code=404, detail="데이터가 없습니다.")
    return item["latest_week"]


def get_week_display(week: str) -> str:
    """주차 YYYYMMDD를 m/d~m/d 형식으로 변환 (목요일~다음주 수요일)"""
    try:
        wed = datetime.strptime(week, "%Y%m%d")
        thu = wed - timedelta(days=6)
        return f"{thu.month}/{thu.day}~{wed.month}/{wed.day}"
    except:
        return week


def get_members(week: str) -> list[dict]:
    """해당 주차 길드원 전체 조회 (자리표시 레코드 is_ghost 제외)"""
    from boto3.dynamodb.conditions import Key
    resp = table.query(
        KeyConditionExpression=Key("week").eq(week)
        & Key("rank").gt(0)
    )
    items = [i for i in resp.get("Items", []) if not i.get("is_ghost")]
    # rank 기준 정렬, Decimal → int 변환
    rows = sorted(
        [{"rank": int(i["rank"]), "name": i["name"], "job": i["job"], "score": int(i["score"]),
          "fine_count": int(i.get("fine_count", 0)), "weapon_tier": i.get("weapon_tier")} for i in items],
        key=lambda x: x["rank"]
    )
    return add_display_ranks(rows)


def _find_member_at_week(week: str, name: str) -> dict | None:
    """해당 주차에서 닉네임으로 회원 레코드 1건 조회 (자리표시 제외)."""
    from boto3.dynamodb.conditions import Key, Attr
    resp = table.query(
        KeyConditionExpression=Key("week").eq(week) & Key("rank").gt(0),
        FilterExpression=Attr("name").eq(name),
    )
    items = [i for i in resp.get("Items", []) if not i.get("is_ghost")]
    return items[0] if items else None


# ── 이상치 탐지 (공통) ─────────────────────────────────────────────
# 리더보드의 이상치 표시 정의. 불성실 참여 탐지는 별도 규칙을 쓴다.
OUTLIER_RATIO = 0.9      # 직전 추세 평균 대비 10% 이상 하락 = 이상치
TRAIL_WEEKS = 3          # 비교 기준: 직전 최대 N주 참여 점수
MIN_TRAIL = 2            # 판정에 필요한 최소 직전 이력 주차 (미만이면 판정 불가)
MIN_PARTICIPATION = 3    # 분석 가능한 최소 참여 주차


def pick_delta_basis(
    weekly: dict[str, int],
    prev_week: str | None,
    latest: str,
    sorted_weeks: list[str],
) -> tuple[str, str | None, int]:
    """상승/하락폭을 무엇과 비교할지 정한다. 반환 (방식, 기준 주차, 공백 주 수).

    - "prev"   : 직전 주차 점수와 비교 (보통의 경우)
    - "rejoin" : 직전 주차에 **레코드 자체가 없는** 복귀 회원.
                 마지막으로 참여한 주차까지의 **평균**과 비교한다.
                 한 주 점수만 집으면 그 주가 유난히 높거나 낮았을 때
                 복귀폭이 통째로 왜곡되므로, 복귀 전 실력을 평균으로 본다.
                 기준 주차는 '마지막으로 뛴 주차'(평균 구간의 끝)다.
    - "none"   : 비교 불가 → 순위에서 제외.

    0점으로 기록된 미참 회원은 복귀가 아니다. 그 주에 길드에 있었고 0 이
    실제 기록이므로, 0 과 비교하면 이번 주 점수가 통째로 상승폭이 된다.
    """
    if not prev_week:
        return "none", None, 0

    if int(weekly.get(prev_week, 0)) > 0:
        return "prev", prev_week, 0
    if prev_week in weekly:
        return "none", None, 0                 # 미참(0점) → 순위 제외

    past = sorted(w for w, s in weekly.items() if s > 0 and w < latest)
    if not past:
        return "none", None, 0                 # 과거 참여 기록이 아예 없음
    basis = past[-1]

    gap = 0
    if basis in sorted_weeks and latest in sorted_weeks:
        gap = sorted_weeks.index(latest) - sorted_weeks.index(basis) - 1
    return "rejoin", basis, gap


def detect_outliers_trailing(
    participating: list[tuple[str, int]],
) -> tuple[set[str], dict[str, float]]:
    """최근 추세(직전 최대 TRAIL_WEEKS주) 기반 이상치 식별.

    Args:
        participating: [(week_str, score), ...] — score>0 + baseline 이상으로 이미 필터된 회원의 참여 주차.

    Returns:
        (outlier_weeks_set, outlier_base):
            outlier_weeks_set: 이상치로 판정된 주차들의 set.
            outlier_base: {week: 그 주차의 판정 기준이 된 직전 N주 평균값}.
                          드롭률 표시 등 사후 가공에 사용.
    """
    outlier_weeks_set: set[str] = set()
    outlier_base: dict[str, float] = {}
    sorted_part = sorted(participating, key=lambda x: x[0])  # 주차 오름차순
    for idx in range(len(sorted_part)):
        w, s = sorted_part[idx]
        prior = [ps for _, ps in sorted_part[max(0, idx - TRAIL_WEEKS):idx]]
        if len(prior) < MIN_TRAIL:   # 직전 이력 부족 → 판정 불가
            continue
        base = sum(prior) / len(prior)
        if base > 0 and s < base * OUTLIER_RATIO:
            outlier_weeks_set.add(w)
            outlier_base[w] = base
    return outlier_weeks_set, outlier_base


def find_latest_consecutive_outlier_group(
    outlier_weeks_sorted: list[str],
    all_weeks_sorted: list[str],
) -> list[str] | None:
    """outlier_weeks 중 인접 연속 길이 ≥ 2인 그룹 가운데 가장 최근 것을 반환.

    Args:
        outlier_weeks_sorted: 오름차순 정렬된 이상치 주차 리스트.
        all_weeks_sorted:     오름차순 정렬된 참여 주차 리스트(인접 판정 기준).

    Returns:
        가장 최근 연속 그룹(주차 리스트). 조건을 만족하는 그룹이 없으면 None.
    """
    if not outlier_weeks_sorted:
        return None
    index_map = {w: i for i, w in enumerate(all_weeks_sorted)}
    groups: list[list[str]] = []
    cur: list[str] = []
    prev_idx = -10
    for w in outlier_weeks_sorted:
        idx = index_map.get(w, -1)
        if idx == prev_idx + 1:
            cur.append(w)
        else:
            if cur:
                groups.append(cur)
            cur = [w]
        prev_idx = idx
    if cur:
        groups.append(cur)
    valid = [g for g in groups if len(g) >= 2]
    return valid[-1] if valid else None


@app.get("/api/data")
def get_data():
    cached = _cache_get("data")
    if cached is not None:
        return cached

    week    = get_latest_week()
    members = get_members(week)

    scores  = [m["score"] for m in members if m["score"] > 0]

    stats = {
        "week":           week,
        "week_display":   get_week_display(week),
        "total":          len(members),
        "active":         len(scores),
        "total_score":    sum(scores),
        "avg_score":      int(sum(scores) / len(scores)) if scores else 0,
        "max_score":      max(scores) if scores else 0,
    }

    result = {
        "stats":            stats,
        "top30":            members[:30],
        "all_members":      members,
    }
    _cache_set("data", result)
    return result


@app.get("/api/week/{week}")
def get_week(week: str):
    members = get_members(week)
    if not members:
        raise HTTPException(status_code=404, detail="해당 주차 데이터가 없습니다.")
    return {"week": week, "week_display": get_week_display(week), "all_members": members}


import json as _json

# 오로라 주간 지하수로 길드 랭킹. 점수는 meaegi, 인원수는 chuchu.gg.
# 주간 갱신이라 5분 캐시.
_SURO_RANK_CACHE = {"ts": 0.0, "data": None}


def _parse_suro_world(html: str, world: str):
    """chuchu.gg /ranking/suro 서버렌더 HTML(RSC flight)에서 해당 월드
    길드 수로 랭킹 배열을 추출한다. 데이터는 이스케이프된 JSON 문자열로 박혀 있다."""
    key = '\\"worldName\\":\\"%s\\"' % world
    i = html.find(key)
    if i < 0:
        return None
    j = html.find('\\"ranking\\":[', i)
    if j < 0:
        return None
    start = html.index('[', j)
    depth = 0
    end = None
    for k in range(start, len(html)):
        c = html[k]
        if c == '[':
            depth += 1
        elif c == ']':
            depth -= 1
            if depth == 0:
                end = k + 1
                break
    if end is None:
        return None
    frag = html[start:end].replace('\\"', '"').replace('\\\\', '\\')
    return _json.loads(frag)


def _fetch_chuchu_suro(world: str = "오로라") -> list[dict]:
    """chuchu.gg 의 해당 월드 길드 수로 랭킹 원본 배열. 실패하면 빈 배열."""
    try:
        resp = httpx.get(
            "https://chuchu.gg/ranking/suro",
            headers={"User-Agent": _UA},
            timeout=15,
            follow_redirects=True,
        )
        resp.raise_for_status()
        return _parse_suro_world(resp.text, world) or []
    except Exception:
        return []


def _fetch_meaegi_suro(date: str, world: str = "오로라") -> list[dict]:
    """meaegi 의 해당 날짜 길드 수로 랭킹. 실패하면 빈 배열."""
    try:
        r = httpx.get(
            _MEAEGI_URL,
            params={"type": "guild", "date": date, "page": 1, "size": 50,
                    "worldName": world, "rankingType": "지하 수로"},
            headers={"User-Agent": _UA, "Accept": "application/json"},
            timeout=15,
        )
        r.raise_for_status()
        return r.json().get("ranking") or []
    except Exception:
        return []


@app.get("/api/suro-ranking")
def get_suro_ranking(refresh: bool = False):
    """오로라 서버 주간 지하수로 길드 랭킹 상위 10.

    점수·순위는 meaegi 에서, 인원수는 chuchu.gg 에서 받아 이름으로 합친다.
    chuchu 한 곳만 쓰면 그 사이트가 주차를 올릴 때까지 표가 멈춘다. 같은 화면의
    타임라인은 meaegi 를 보기 때문에 둘이 어긋나 보였다(실측 10/29: meaegi 는
    10-29 보유, chuchu 는 10-22 까지). 인원수는 meaegi 응답에 없는 값이라
    chuchu 가 올라오는 대로 따라간다 — 천천히 변하는 값이라 직전 주차 것을 써도
    된다. 비어 있으면 화면에서 인원수만 빠진다.
    """
    now = time.time()
    floor = 15 if refresh else 300
    if _SURO_RANK_CACHE["data"] and now - _SURO_RANK_CACHE["ts"] < floor:
        return _SURO_RANK_CACHE["data"]

    # 인원수 — 길드 이름으로 붙인다. chuchu 쪽 기준 날짜도 같이 들고 간다.
    chuchu = _fetch_chuchu_suro()
    counts = {
        g.get("guild_name"): int((g.get("basic") or {}).get("guild_user_count") or 0)
        for g in chuchu if g.get("guild_name")
    }
    members_date = chuchu[0].get("date") if chuchu else None

    # 점수 — 기준 날짜는 '최신 주차(정산 수요일) + 1일'. 타임라인 마지막 점과 같다.
    # 그 날짜가 아직 없으면 한 주씩 거슬러 찾는다. 하루씩 빼면 주 중간의
    # 미완결 집계를 집어오게 되므로 반드시 7일 단위로 물러난다.
    try:
        d0 = datetime.strptime(get_latest_week(), "%Y%m%d") + timedelta(days=1)
    except Exception:
        d0 = datetime.now()
    rk, date = [], None
    for back in range(4):
        d = (d0 - timedelta(days=7 * back)).strftime("%Y-%m-%d")
        rk = _fetch_meaegi_suro(d)
        if rk:
            date = d
            break

    if rk:
        rows = [
            {
                "rank":    g.get("ranking"),
                "name":    g.get("guild_name", ""),
                "point":   int(g.get("guild_point") or 0),
                "members": counts.get(g.get("guild_name")) or 0,
                "master":  g.get("guild_master_name", ""),
            }
            for g in rk[:10]
        ]
    elif chuchu:                 # meaegi 가 죽었을 때는 chuchu 단독으로 버틴다
        date = members_date
        rows = [
            {
                "rank":    g.get("ranking"),
                "name":    g.get("guild_name", ""),
                "point":   int(g.get("guild_point") or 0),
                "members": int((g.get("basic") or {}).get("guild_user_count") or 0),
                "master":  g.get("guild_master_name", ""),
            }
            for g in chuchu[:10]
        ]
    else:
        if _SURO_RANK_CACHE["data"]:
            return {**_SURO_RANK_CACHE["data"], "stale": True}
        raise HTTPException(status_code=502, detail="수로 랭킹을 불러오지 못했습니다.")

    out = {
        "date":         date,
        "members_date": members_date,
        "world":        "오로라",
        "our_guild":    "나비",
        "ranking":      rows,
        "fetched_at":   int(now),
    }
    _SURO_RANK_CACHE.update(ts=now, data=out)
    return out


# 오로라 상위 길드 주간 타임라인. 외부(meaegi) 주차별 조회라 6시간 캐시.
_AURORA_TL_CACHE = {"ts": 0.0, "data": None}
_MEAEGI_URL = "https://meaegi.com/api/maplestory/ranking/guild"
_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
       "AppleWebKit/537.36 (KHTML, like Gecko)")
# 길드별 고정 색상. 순위가 바뀌어도 선 색이 튀지 않게 이름 기준으로 고정한다.
_GUILD_COLORS = {
    "뷰티": "#eb6834", "니니": "#1baf7a", "피너": "#eda100", "은인": "#e87ba4",
    "나비": "#4f8ef7", "이별": "#9085e9", "귀신": "#e34948", "투썸": "#00a37a",
    "Rose": "#d55181", "천상": "#8a94a6",
}
_COLOR_POOL = ["#7c8cf8", "#3fb0c9", "#c98f3f", "#b45fd1", "#5fa85f",
               "#d16b6b", "#6bd1c0", "#c0c06b"]


def _all_weeks() -> list[str]:
    """DB에 적재된 주차 키 목록(오름차순). METADATA 제외."""
    from boto3.dynamodb.conditions import Attr
    weeks: set[str] = set()
    resp = table.scan(
        FilterExpression=Attr("rank").gt(0),
        ProjectionExpression="#w", ExpressionAttributeNames={"#w": "week"},
    )
    while True:
        for i in resp.get("Items", []):
            w = i.get("week")
            if w and w != "METADATA":
                weeks.add(w)
        if "LastEvaluatedKey" not in resp:
            break
        resp = table.scan(
            FilterExpression=Attr("rank").gt(0),
            ProjectionExpression="#w", ExpressionAttributeNames={"#w": "week"},
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
    return sorted(weeks)


@app.get("/api/aurora-timeline")
async def get_aurora_timeline(refresh: bool = False, weeks_limit: int = 24):
    """오로라 상위 10 길드의 주간 수로 점수 추이.

    수로는 목~수 주기이고 NEXON 은 '전일 데이터'만 제공한다. 그래서 주차 키
    (정산 수요일)로 조회하면 화요일까지의 부분 집계가 나온다.
    완결된 주차는 '주차 키 + 1일(목)' 스냅샷이므로 그 날짜로 조회한다.
    """
    now = time.time()
    floor = 60 if refresh else 21600      # 새로고침 60초, 평시 6시간
    if _AURORA_TL_CACHE["data"] and now - _AURORA_TL_CACHE["ts"] < floor:
        return _AURORA_TL_CACHE["data"]

    weeks = _all_weeks()[-max(2, weeks_limit):]
    if not weeks:
        raise HTTPException(status_code=404, detail="주차 데이터가 없습니다.")

    sem = asyncio.Semaphore(5)

    async def fetch(client: httpx.AsyncClient, week: str):
        # 완결 주차 = 정산 수요일 + 1일(목) 스냅샷
        d = (datetime.strptime(week, "%Y%m%d") + timedelta(days=1)).strftime("%Y-%m-%d")
        params = {"type": "guild", "date": d, "page": 1, "size": 50,
                  "worldName": "오로라", "rankingType": "지하 수로"}
        async with sem:
            try:
                r = await client.get(_MEAEGI_URL, params=params,
                                     headers={"User-Agent": _UA,
                                              "Accept": "application/json"},
                                     timeout=15.0)
                r.raise_for_status()
                rk = r.json().get("ranking") or []
                return week, {g["guild_name"]: int(g["guild_point"]) for g in rk}
            except Exception:
                return week, None

    try:
        async with httpx.AsyncClient() as client:
            pairs = await asyncio.gather(*[fetch(client, w) for w in weeks])
    except Exception:
        if _AURORA_TL_CACHE["data"]:
            return {**_AURORA_TL_CACHE["data"], "stale": True}
        raise HTTPException(status_code=502, detail="타임라인 조회 실패")

    snaps = {w: m for w, m in pairs if m}
    ok_weeks = [w for w in weeks if w in snaps]
    if len(ok_weeks) < 2:
        if _AURORA_TL_CACHE["data"]:
            return {**_AURORA_TL_CACHE["data"], "stale": True}
        raise HTTPException(status_code=502, detail="타임라인 데이터 부족")

    # 최신 주차 상위 10 길드를 기준으로 시계열 구성
    latest = snaps[ok_weeks[-1]]
    top10 = [n for n, _ in sorted(latest.items(), key=lambda kv: -kv[1])[:10]]

    pool = iter(_COLOR_POOL)
    series = []
    for name in top10:
        color = _GUILD_COLORS.get(name) or next(pool, "#8a94a6")
        row = {"n": name, "c": color,
               "d": [snaps[w].get(name) for w in ok_weeks]}
        if name == "나비":
            row["our"] = True
        series.append(row)

    def label(week: str) -> str:
        wed = datetime.strptime(week, "%Y%m%d")
        return f"{wed.month}/{wed.day}"

    out = {
        "weeks": [label(w) for w in ok_weeks],
        "week_keys": ok_weeks,
        "series": series,
        "fetched_at": int(now),
    }
    _AURORA_TL_CACHE.update(ts=now, data=out)
    return out


@app.get("/api/history")
def get_history():
    cached = _cache_get("history")
    if cached is not None:
        return cached

    from boto3.dynamodb.conditions import Attr
    resp = table.scan(FilterExpression=Attr("rank").gt(0))
    items = resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = table.scan(
            FilterExpression=Attr("rank").gt(0),
            ExclusiveStartKey=resp["LastEvaluatedKey"]
        )
        items.extend(resp.get("Items", []))

    weeks = defaultdict(list)
    for item in items:
        week = item["week"]
        if week == "METADATA":
            continue
        if item.get("is_ghost"):
            continue  # 벌금 이월용 자리표시 — 점수 통계 제외
        weeks[week].append(int(item["score"]))

    def quantile(arr, p):
        if not arr: return 0
        s = sorted(arr)
        idx = p * (len(s) - 1)
        lo, hi = int(idx), min(int(idx) + 1, len(s) - 1)
        return int(s[lo] + (s[hi] - s[lo]) * (idx - lo))

    result = []
    for week in sorted(weeks.keys()):
        scores = weeks[week]
        active = [s for s in scores if s > 0]
        mean = int(sum(active) / len(active)) if active else 0
        stddev = int((sum((s - mean) ** 2 for s in active) / len(active)) ** 0.5) if active else 0
        result.append({
            "week": week,
            "week_display": get_week_display(week),
            "total_score": sum(active),
            "active": len(active),
            "mean": mean,
            "stddev": stddev,
            "median_score": quantile(active, 0.5),
            "q1": quantile(active, 0.25),
            "q3": quantile(active, 0.75),
        })
    _cache_set("history", result)
    return result


@app.get("/api/member/{name}")
def get_member_history(name: str, naby_admin: str = Cookie(None)):
    """회원 히스토리 — 벌금 누적 납부 횟수(fine_count)는 관리자에게만 포함"""
    from boto3.dynamodb.conditions import Attr
    admin = _verify_session(naby_admin) is not None

    resp = table.scan(FilterExpression=Attr("name").eq(name) & Attr("rank").gt(0))
    items = resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = table.scan(
            FilterExpression=Attr("name").eq(name) & Attr("rank").gt(0),
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
        items.extend(resp.get("Items", []))

    # 자리표시 레코드는 히스토리 표시에서 제외 (점수 0 / 가짜 rank)
    items = [i for i in items if not i.get("is_ghost")]

    history = sorted(
        [
            {
                "week":         i["week"],
                "week_display": get_week_display(i["week"]),
                "rank":         int(i["rank"]),
                "job":          i["job"],
                "score":        int(i["score"]),
                **({"fine_count": int(i.get("fine_count", 0))} if admin else {}),
            }
            for i in items
        ],
        key=lambda x: x["week"],
    )
    result = {"name": name, "history": history}
    if admin:
        result["fine_count"] = int(items and history[-1].get("fine_count", 0) or 0)
    return result


async def _nexon_get(client: httpx.AsyncClient, path: str, params: dict) -> dict:
    headers = {"x-nxopen-api-key": NEXON_API_KEY}
    r = await client.get(f"{NEXON_BASE}{path}", params=params, headers=headers, timeout=10.0)
    r.raise_for_status()
    return r.json()


async def _get_ocid(client: httpx.AsyncClient, name: str) -> str:
    if name in _ocid_cache:
        return _ocid_cache[name]
    data = await _nexon_get(client, "/id", {"character_name": name})
    ocid = data.get("ocid")
    if not ocid:
        raise HTTPException(status_code=404, detail="character_not_found")
    _ocid_cache[name] = ocid
    return ocid


def _weapon_tier_from_name(weapon_name: str) -> str | None:
    """무기 이름으로 등급 판별. 제네시스/데스티니 무기는 이름이 각각
    '제네시스'/'데스티니'로 시작한다. (해방 무기는 이 접두어가 고유하다)"""
    w = (weapon_name or "").strip()
    if w.startswith("데스티니"):
        return "destiny"
    if w.startswith("제네시스"):
        return "genesis"
    return None


async def _fetch_weapon_tier(client: httpx.AsyncClient, name: str) -> tuple[str | None, str]:
    """캐릭터의 착용 무기 등급과 원본 무기명을 반환. (tier, weapon_name)
    tier 는 'genesis' | 'destiny' | None."""
    ocid = await _get_ocid(client, name)
    data = await _nexon_get(client, "/character/item-equipment", {"ocid": ocid})
    weapon_name = ""
    for it in data.get("item_equipment", []) or []:
        # 주무기 슬롯만 확인 (보조무기/엠블렘 제외)
        if it.get("item_equipment_part") == "무기" or it.get("item_equipment_slot") == "무기":
            weapon_name = it.get("item_name") or ""
            break
    return _weapon_tier_from_name(weapon_name), weapon_name


# 나비 길드 현재 인원 (NEXON /guild/basic). 하루 단위 갱신이라 1시간 캐시.
_GUILD_COUNT_CACHE = {"ts": 0.0, "data": None}


@app.get("/api/guild-count")
async def get_guild_count(refresh: bool = False):
    """나비 길드 현재 등록 인원(캐릭터 수). NEXON 데이터는 하루 단위(전일 기준)."""
    now = time.time()
    floor = 60 if refresh else 3600
    if _GUILD_COUNT_CACHE["data"] and now - _GUILD_COUNT_CACHE["ts"] < floor:
        return _GUILD_COUNT_CACHE["data"]
    if not NEXON_API_KEY:
        if _GUILD_COUNT_CACHE["data"]:
            return _GUILD_COUNT_CACHE["data"]
        raise HTTPException(status_code=503, detail="NEXON_API_KEY 미설정")
    try:
        async with httpx.AsyncClient() as client:
            gid = (await _nexon_get(
                client, "/guild/id",
                {"guild_name": "나비", "world_name": "오로라"},
            )).get("oguild_id")
            basic = await _nexon_get(client, "/guild/basic", {"oguild_id": gid})
    except Exception:
        if _GUILD_COUNT_CACHE["data"]:
            return {**_GUILD_COUNT_CACHE["data"], "stale": True}
        raise HTTPException(status_code=502, detail="길드 인원 조회 실패")
    out = {
        "user_count": int(basic.get("guild_user_count") or 0),     # 계정 수
        "char_count": int(basic.get("guild_member_count") or 0),   # 캐릭터 수(부캐 포함)
        "guild": basic.get("guild_name") or "나비",
        "date": (basic.get("date") or "")[:10] or None,
    }
    _GUILD_COUNT_CACHE.update(ts=now, data=out)
    return out


@app.get("/api/member/{name}/profile")
async def get_member_profile(name: str):
    if not NEXON_API_KEY:
        raise HTTPException(status_code=503, detail="NEXON_API_KEY 미설정")

    cached = _profile_cache.get(name)
    if cached and (time.time() - cached[0] < PROFILE_TTL):
        return cached[1]

    async with httpx.AsyncClient() as client:
        try:
            ocid = await _get_ocid(client, name)
        except httpx.HTTPStatusError as e:
            status = e.response.status_code
            if status in (400, 404):
                raise HTTPException(status_code=404, detail="character_not_found")
            raise HTTPException(status_code=502, detail=f"nexon_error_{status}")

        try:
            basic, stat, hexa = await asyncio.gather(
                _nexon_get(client, "/character/basic", {"ocid": ocid}),
                _nexon_get(client, "/character/stat", {"ocid": ocid}),
                _nexon_get(client, "/character/hexamatrix", {"ocid": ocid}),
            )
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=502, detail=f"nexon_error_{e.response.status_code}")

    combat_power = None
    for s in stat.get("final_stat", []) or []:
        if s.get("stat_name") == "전투력":
            try:
                combat_power = int(s["stat_value"])
            except (TypeError, ValueError):
                pass
            break

    profile = {
        "name":         basic.get("character_name"),
        "level":        basic.get("character_level"),
        "exp_rate":     basic.get("character_exp_rate"),
        "world":        basic.get("world_name"),
        "job":          basic.get("character_class"),
        "job_level":    basic.get("character_class_level"),
        "guild":        basic.get("character_guild_name"),
        "image":        basic.get("character_image"),
        "combat_power": combat_power,
        "hexa_cores": [
            {
                "name":  c.get("hexa_core_name"),
                "level": c.get("hexa_core_level"),
                "type":  c.get("hexa_core_type"),
            }
            for c in (hexa.get("character_hexa_core_equipment") or [])
        ],
    }

    _profile_cache[name] = (time.time(), profile)
    return profile


@app.post("/api/refresh-weapon-marks")
async def refresh_weapon_marks(_admin: str = Depends(require_editor)):
    """최신 주차 회원 전원의 착용 무기를 넥슨 API로 조회해 weapon_tier 를 갱신한다.
    무기는 자주 바뀌지 않으므로 이 갱신은 관리자가 필요할 때만 수동 실행한다.

    - 성공 + 제네시스/데스티니 → weapon_tier SET
    - 성공 + 해당 없음 → weapon_tier REMOVE
    - 조회 실패(캐릭터 없음/개명/API 오류) → 기존 값 유지 (덮어쓰지 않음)
    """
    if not NEXON_API_KEY:
        raise HTTPException(status_code=503, detail="NEXON_API_KEY 미설정")

    from boto3.dynamodb.conditions import Key

    latest = get_latest_week()
    resp = table.query(KeyConditionExpression=Key("week").eq(latest) & Key("rank").gt(0))
    members = [i for i in resp.get("Items", []) if not i.get("is_ghost")]

    sem = asyncio.Semaphore(8)   # 넥슨 rate limit 보호
    counts = {"genesis": 0, "destiny": 0, "none": 0, "failed": 0}
    samples: list[str] = []
    updates: list[tuple[int, str | None]] = []   # (rank, tier|None) — 성공 건만

    async with httpx.AsyncClient() as client:
        async def one(item):
            name = item.get("name")
            rank = int(item["rank"])
            async with sem:
                try:
                    tier, wname = await _fetch_weapon_tier(client, name)
                except Exception:
                    counts["failed"] += 1
                    return
                updates.append((rank, tier))
                if tier:
                    counts[tier] += 1
                    if len(samples) < 12:
                        samples.append(f"{name}: {wname}")
                else:
                    counts["none"] += 1
        await asyncio.gather(*[one(m) for m in members])

    # DynamoDB 반영 — 성공 건만 (실패 건은 기존 값 유지)
    for rank, tier in updates:
        if tier:
            table.update_item(
                Key={"week": latest, "rank": rank},
                UpdateExpression="SET weapon_tier = :t",
                ExpressionAttributeValues={":t": tier},
            )
        else:
            table.update_item(
                Key={"week": latest, "rank": rank},
                UpdateExpression="REMOVE weapon_tier",
            )

    _cache_clear()
    return {
        "week": latest,
        "total": len(members),
        "genesis": counts["genesis"],
        "destiny": counts["destiny"],
        "none": counts["none"],
        "failed": counts["failed"],
        "samples": samples,   # 판별 검증용 — 실제 감지된 무기명 일부
    }


# ── 커트라인 (관리자 페이지에서 설정, 업로드 스크립트가 같은 값을 읽는다) ──
CUTOFF_MIN, CUTOFF_MAX = 1, 1_000_000


def get_cutoff() -> int:
    """METADATA.cutoff_score. 설정 전이면 guild_config 기본값."""
    cached = _cache_get("cutoff")
    if cached is not None:
        return cached
    meta = table.get_item(Key={"week": "METADATA", "rank": 0}).get("Item") or {}
    try:
        value = int(meta.get("cutoff_score") or DEFAULT_CUTOFF)
    except (TypeError, ValueError):
        value = DEFAULT_CUTOFF
    _cache_set("cutoff", value)
    return value


@app.get("/api/cutoff")
def read_cutoff(_admin: str = Depends(require_admin)):
    meta = table.get_item(Key={"week": "METADATA", "rank": 0}).get("Item") or {}
    return {
        "cutoff": get_cutoff(),
        "updated_by": meta.get("cutoff_updated_by"),
        "updated_at": meta.get("cutoff_updated_at"),
    }


@app.put("/api/cutoff")
def update_cutoff(payload: dict = Body(...), admin: str = Depends(require_editor)):
    """커트라인 변경. 다음 업로드부터 이 값 미만(0점 포함)이 벌금 대상이 된다."""
    try:
        value = int(str(payload.get("cutoff", "")).replace(",", "").strip())
    except ValueError:
        raise HTTPException(status_code=400, detail="숫자로 입력해주세요.")
    if not (CUTOFF_MIN <= value <= CUTOFF_MAX):
        raise HTTPException(status_code=400, detail="커트라인 값이 범위를 벗어났습니다.")
    table.update_item(
        Key={"week": "METADATA", "rank": 0},
        UpdateExpression="SET cutoff_score = :c, cutoff_updated_by = :b, cutoff_updated_at = :t",
        ExpressionAttributeValues={":c": value, ":b": admin, ":t": _kst_now_iso()},
    )
    _cache_clear()
    return {"cutoff": value, "updated_by": admin}


@app.get("/api/zero-score/{week}")
def get_zero_score_members(week: str, _admin: str = Depends(require_admin)):
    """벌금 납부 대상자 조회 — 해당 주차 0점·커트라인 미달 + 미해결 부과 이월 회원
    - 커트라인 미달 주차는 업로드 시 pending_weeks 에 들어오므로 pending 으로 함께 잡힌다
    - left_guild = True 회원은 자동 제외
    - 응답에 pending_weeks / pending_count / is_carryover 필드 포함
    """
    from boto3.dynamodb.conditions import Key, Attr

    cache_key = f"zero-score:{week}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached
    CUTOFF_SCORE = get_cutoff()

    # 해당 주차 전체 회원 조회 (점수 필터 없이)
    resp = table.query(
        KeyConditionExpression=Key("week").eq(week) & Key("rank").gt(0)
    )
    all_week_items = resp.get("Items", [])

    # 표시 대상 필터: 커트라인 미만(0점 포함) OR pending 잔존 OR 이번 주 결제 처리됨,
    # left_guild != True, 이번 주 면제 != True
    # (이번 주 결제 처리된 회원도 "벌금 취소" 버튼으로 되돌릴 수 있도록 목록에 유지)
    items: list[dict] = []
    for i in all_week_items:
        if bool(i.get("left_guild")):
            continue
        exempt_weeks = set(i.get("fine_exempt_weeks") or [])
        if week in exempt_weeks:
            continue  # 이번 주 벌금 면제 처리된 회원 제외
        score = int(i.get("score", 0))
        pending = list(i.get("pending_weeks") or [])
        paid_this_week = i.get("last_fine_week") == week
        # 0점·커트라인 미달은 업로드 시점과 무관하게 점수로 바로 판단한다
        # (커트라인 정책 도입 전에 올린 주차의 미달자도 목록에 뜨도록)
        is_ghost = bool(i.get("is_ghost"))
        below = (not is_ghost) and score < CUTOFF_SCORE
        if below or len(pending) > 0 or paid_this_week:
            items.append(i)

    if not items:
        empty = {"week": week, "members": [], "cutoff": CUTOFF_SCORE}
        _cache_set(cache_key, empty)
        return empty

    zero_names = {i["name"] for i in items}

    # 0점 회원의 모든 주차 score를 한 번의 scan으로 수집
    all_resp = table.scan(FilterExpression=Attr("rank").gt(0))
    all_items = all_resp.get("Items", [])
    while "LastEvaluatedKey" in all_resp:
        all_resp = table.scan(
            FilterExpression=Attr("rank").gt(0),
            ExclusiveStartKey=all_resp["LastEvaluatedKey"],
        )
        all_items.extend(all_resp.get("Items", []))

    weekly_by_name: dict[str, dict[str, int]] = defaultdict(dict)
    for i in all_items:
        name = i.get("name")
        if name in zero_names and i.get("week") != "METADATA":
            weekly_by_name[name][i["week"]] = int(i.get("score", 0))

    def calc_consecutive(name: str) -> int:
        weekly = weekly_by_name.get(name, {})
        sorted_weeks = sorted(weekly.keys(), reverse=True)
        if not sorted_weeks or sorted_weeks[0] != week:
            return 0
        count = 0
        for w in sorted_weeks:
            if weekly[w] == 0:
                count += 1
            else:
                break
        return count

    def _build_row(i):
        pending = list(i.get("pending_weeks") or [])
        score = int(i.get("score", 0))
        is_ghost = bool(i.get("is_ghost"))
        # 이번 주 외의 미해결 주차가 남아 있으면 이월 (이번 주 미달로 생긴 pending 은 이월이 아님)
        carried = any(w != week for w in pending)
        return {
            # 자리표시 레코드는 실제 등수가 없으므로 "-" 표시
            "rank":               "-" if is_ghost else int(i["rank"]),
            "name":               i["name"],
            "job":                i["job"],
            "score":              score,
            "fine_count":         int(i.get("fine_count", 0)),
            "last_fine_week":     i.get("last_fine_week"),
            "consecutive_misses": calc_consecutive(i["name"]),
            "pending_weeks":      pending,
            "pending_count":      len(pending),
            # 이번 주는 정상 참여(score > 0)인데 과거 미해결로 잔존하는 이월 회원
            # 자리표시 레코드도 이월 케이스이므로 동일 처리
            "is_carryover":       carried or is_ghost,
            # 이번 주 참여는 했지만 커트라인 미만
            "below_cutoff":       (not is_ghost) and 0 < score < CUTOFF_SCORE,
            "is_ghost":           is_ghost,
            # 감사 정보: 어느 관리자가 언제 어떤 작업을 했는지
            "processed_by":       i.get("processed_by"),
            "processed_at":       i.get("processed_at"),
            "processed_action":   i.get("processed_action"),
        }

    # 자리표시(ghost)는 마지막으로, 일반 회원은 rank 순으로 정렬
    zero_members = sorted(
        [_build_row(i) for i in items],
        key=lambda x: (x["rank"] == "-", x["rank"] if x["rank"] != "-" else 0),
    )
    result = {"week": week, "members": zero_members, "cutoff": CUTOFF_SCORE}
    _cache_set(cache_key, result)
    return result


@app.post("/api/fine/{week}/{name}")
def record_fine_payment(week: str, name: str, _admin: str = Depends(require_editor)):
    """벌금 납부 기록 (미해결 pending_weeks 일괄 처리)

    - 회원의 pending_weeks가 N개면 한 번 클릭으로 fine_count += N
    - pending_weeks가 비었으면 단일 부과 (fine_count += 1) 폴백
    - last_fine_week == week 이면 차단 (이미 이번 주 처리 완료)
    - left_guild == True 이면 차단
    """
    from boto3.dynamodb.conditions import Key, Attr

    resp = table.query(
        KeyConditionExpression=Key("week").eq(week) & Key("rank").gt(0),
        FilterExpression=Attr("name").eq(name)
    )
    items = resp.get("Items", [])
    if not items:
        raise HTTPException(status_code=404, detail="길드원을 찾을 수 없습니다.")

    member = items[0]

    if bool(member.get("left_guild")):
        raise HTTPException(status_code=400, detail="길드 탈퇴 처리된 회원입니다.")

    last_fine_week = member.get("last_fine_week")
    if last_fine_week == week:
        raise HTTPException(status_code=400, detail="이 주차에 이미 벌금이 부과되었습니다.")

    cur_fine_count = int(member.get("fine_count", 0))
    pending_weeks = list(member.get("pending_weeks") or [])
    process_count = max(len(pending_weeks), 1)
    new_fine_count = cur_fine_count + process_count

    # 누진 산식: amount(N회차) = 10 × N (회차당 10개씩 증가)
    total_amount = sum(10 * fc for fc in range(cur_fine_count + 1, new_fine_count + 1))

    # 취소 대비: 처리한 pending_weeks / 처리 건수를 백업 필드로 저장 후 pending_weeks 제거
    # processed_by/at/action: 어느 관리자가 언제 어떤 작업을 했는지 감사 기록
    table.update_item(
        Key={"week": week, "rank": int(member["rank"])},
        UpdateExpression=(
            "SET fine_count = :fc, last_fine_week = :lfw, "
            "paid_pending_weeks = :pp, paid_pending_count = :pc, "
            "processed_by = :pb, processed_at = :pat, processed_action = :pact "
            "REMOVE pending_weeks"
        ),
        ExpressionAttributeValues={
            ":fc": new_fine_count,
            ":lfw": week,
            ":pp": pending_weeks,
            ":pc": process_count,
            ":pb": _admin,
            ":pat": _kst_now_iso(),
            ":pact": "납부",
        },
    )

    _cache_clear()
    return {
        "name":            name,
        "fine_count":      new_fine_count,
        "processed_count": process_count,
        "total_amount":    total_amount,
        "week":            week,
    }


@app.delete("/api/fine/{week}/{name}")
def undo_fine_payment(week: str, name: str, _admin: str = Depends(require_editor)):
    """벌금 납부 취소 (이번 주 부과 건만 취소, 취소 후 last_fine_week 제거하여 재부과 가능 상태로 전환)"""
    from boto3.dynamodb.conditions import Key, Attr

    resp = table.query(
        KeyConditionExpression=Key("week").eq(week) & Key("rank").gt(0),
        FilterExpression=Attr("name").eq(name)
    )
    items = resp.get("Items", [])
    if not items:
        raise HTTPException(status_code=404, detail="길드원을 찾을 수 없습니다.")

    member = items[0]
    fine_count = int(member.get("fine_count", 0))
    last_fine_week = member.get("last_fine_week")

    # 이번 주 부과된 벌금만 취소 대상
    if last_fine_week != week:
        raise HTTPException(status_code=400, detail="이 주차에 부과된 벌금이 없습니다.")
    if fine_count <= 0:
        raise HTTPException(status_code=400, detail="취소할 누적 벌금이 없습니다.")

    # 결제 시 저장한 백업으로 정확한 차감 + pending_weeks 복원
    paid_pending = list(member.get("paid_pending_weeks") or [])
    paid_count = int(member.get("paid_pending_count", 1))
    if paid_count <= 0:
        paid_count = 1
    fine_count = max(0, fine_count - paid_count)

    # last_fine_week / 백업 필드 / 처리자 감사필드 제거. pending_weeks는 복원이 있을 때만 SET
    if paid_pending:
        table.update_item(
            Key={"week": week, "rank": int(member["rank"])},
            UpdateExpression=(
                "SET fine_count = :fc, pending_weeks = :pw "
                "REMOVE last_fine_week, paid_pending_weeks, paid_pending_count, "
                "processed_by, processed_at, processed_action"
            ),
            ExpressionAttributeValues={":fc": fine_count, ":pw": paid_pending},
        )
    else:
        table.update_item(
            Key={"week": week, "rank": int(member["rank"])},
            UpdateExpression=(
                "SET fine_count = :fc "
                "REMOVE last_fine_week, paid_pending_weeks, paid_pending_count, "
                "processed_by, processed_at, processed_action"
            ),
            ExpressionAttributeValues={":fc": fine_count},
        )

    _cache_clear()
    return {"name": name, "fine_count": fine_count, "week": week}


@app.post("/api/leave-guild/{name}")
def leave_guild(name: str, _admin: str = Depends(require_editor)):
    """길드 탈퇴 처리 — 벌금 납부 섹션에서만 제외
    - 최신 주차 레코드에 left_guild = True SET
    - pending_weeks 모두 소멸 (REMOVE)
    - 다른 화면(전체 길드원/리더보드/히스토리)에는 영향 없음
    """
    from boto3.dynamodb.conditions import Key, Attr

    latest = get_latest_week()
    resp = table.query(
        KeyConditionExpression=Key("week").eq(latest) & Key("rank").gt(0),
        FilterExpression=Attr("name").eq(name)
    )
    items = resp.get("Items", [])
    if not items:
        raise HTTPException(status_code=404, detail="길드원을 찾을 수 없습니다.")

    member = items[0]
    table.update_item(
        Key={"week": latest, "rank": int(member["rank"])},
        UpdateExpression=(
            "SET left_guild = :t, "
            "processed_by = :pb, processed_at = :pat, processed_action = :pact "
            "REMOVE pending_weeks"
        ),
        ExpressionAttributeValues={
            ":t": True,
            ":pb": _admin,
            ":pat": _kst_now_iso(),
            ":pact": "탈퇴",
        },
    )
    _cache_clear()
    return {"name": name, "left_guild": True, "week": latest}


@app.post("/api/spec-down/{name}")
def confirm_spec_down(name: str, _admin: str = Depends(require_editor)):
    """스펙 다운 인정 — 감지된 주차를 그 회원의 새 기준선으로 SET.

    장비 환산 점수가 실제로 하락한 것이 확인된 회원만 대상이다(탐지 시스템의
    '스펙 다운 감지' 태그). 인정하면 그 주차 이전 기록은 판정에서 제외되어,
    낮아진 스펙에 맞는 새 점수대가 그 회원의 기준이 된다. 이 처리가 없으면
    예전 고점 기록이 계속 기대치를 끌어올려 매주 탐지되는 문제가 생긴다.

    누적 탐지 횟수는 기준선 이전 기록이 판정에서 빠져도 사라지면 안 되므로
    (히스토리 관리 목적), 인정 시점의 횟수를 spec_down_prior_count 로 동결하고
    이후 새 기준선에서 발생한 건만 여기에 더한다.
    """
    detection = get_detection(_admin=_admin)
    hit = next((h for h in detection["detected"] if h["name"] == name), None)
    if hit is None:
        raise HTTPException(
            status_code=400,
            detail="이번 주 탐지 목록에 없는 회원입니다.",
        )
    if hit.get("tag") != "스펙 다운 감지":
        raise HTTPException(
            status_code=400,
            detail="장비 스펙 하락이 확인되지 않은 회원입니다. "
                   "'스펙 다운 감지' 태그가 붙은 경우에만 인정할 수 있습니다.",
        )

    week = detection["week"]
    member = _find_member_at_week(week, name)
    if member is None:
        raise HTTPException(status_code=404, detail="최신 주차 데이터가 없습니다.")

    prior = int(hit.get("detected_count") or 0)
    table.update_item(
        Key={"week": week, "rank": int(member["rank"])},
        UpdateExpression="SET spec_down_from_week = :sd, spec_down_prior_count = :pc",
        ExpressionAttributeValues={":sd": week, ":pc": prior},
    )

    _cache_clear()
    return {
        "name":                name,
        "spec_down_from_week": week,
        "spec_down_prior_count": prior,
        "spec_change_pct":     hit.get("spec_change_pct"),
    }


@app.delete("/api/spec-down/{name}")
def cancel_spec_down(name: str, _admin: str = Depends(require_editor)):
    """스펙 다운 인정 취소 — 이번 주차에 처리한 건만 되돌린다.

    오클릭 복구용이므로 처리한 그 주차 안에서만 허용한다. 다음 주차 데이터가
    올라오면 기준선이 이월되어 이미 판정에 반영된 상태이므로 되돌리지 않는다.
    """
    latest = get_latest_week()
    member = _find_member_at_week(latest, name)
    if member is None:
        raise HTTPException(status_code=404, detail="길드원을 찾을 수 없습니다.")
    if (member.get("spec_down_from_week") or "") != latest:
        raise HTTPException(
            status_code=400,
            detail="이번 주차에 인정 처리된 회원만 취소할 수 있습니다.",
        )

    table.update_item(
        Key={"week": latest, "rank": int(member["rank"])},
        UpdateExpression="REMOVE spec_down_from_week, spec_down_prior_count",
    )

    _cache_clear()
    return {"name": name, "cancelled": True, "week": latest}


# 길드 단위 baseline 설정 기능은 제거했다.
#
# 단체 하락(보약 효과 종료 등)은 탐지 판정의 환경 보정이 매주 자동으로 상쇄한다.
#   env = median(전 회원 이번주 ÷ 직전 추세),  기대치 = 본인 추세 x env
# 실측상 전체 -7.7% 주차에서 보정 전 16명이던 탐지가 보정 후 4명으로,
# 평상시와 같은 수준을 유지했다.
#
# 반면 baseline 을 설정하면 그 이전 주차가 판정 구간에서 통째로 빠져
# 누적 탐지 이력이 소실된다(실측 31명 42건 -> 6명 6건). 얻는 것은 개인 평균의
# 변화뿐인데 그 값은 어느 화면에도 노출되지 않는다. 되돌리는 수단도 없었다.
#
# guild_baseline_from_week 읽기 경로는 남겨 둔다. 현재 미설정이라 무동작이며,
# 과거에 값이 설정된 환경에서도 거동이 달라지지 않도록 하기 위함이다.
# 개인 단위 예외는 spec_down_from_week 가 담당한다(이력 동결 + 주차 내 취소).




@app.post("/api/rename-member")
def rename_member(payload: dict = Body(...), _admin: str = Depends(require_editor)):
    """닉네임 변경(이관) — 기존 닉네임의 모든 주차 레코드를 신규 닉네임으로 변경.

    - 점수/벌금 등 모든 히스토리는 레코드에 그대로 붙어 있으므로 name 필드만
      바꾸면 신규 닉네임이 히스토리를 그대로 인수받는다.
    - 이름 변경으로 끊긴 벌금 carry-forward를 복원하기 위해, 통합된 회원의
      누적 상태(fine_count/last_fine_week/spec_down/면제주차)를 최신 주차 레코드에
      반영한다. (max/min/합집합 기반이라 재실행해도 안전)
    - 같은 주차에 두 닉네임이 모두 존재하면 자동 병합은 위험하므로 차단한다.
    """
    from boto3.dynamodb.conditions import Attr

    old = unicodedata.normalize("NFC", (payload.get("old_name") or "").strip())
    new = unicodedata.normalize("NFC", (payload.get("new_name") or "").strip())
    if not old or not new:
        raise HTTPException(status_code=400, detail="기존/신규 닉네임을 모두 입력하세요.")
    if old == new:
        raise HTTPException(status_code=400, detail="기존과 신규 닉네임이 동일합니다.")

    def scan_by_name(nm: str) -> list[dict]:
        items: list[dict] = []
        resp = table.scan(FilterExpression=Attr("name").eq(nm))
        items += resp.get("Items", [])
        while "LastEvaluatedKey" in resp:
            resp = table.scan(
                FilterExpression=Attr("name").eq(nm),
                ExclusiveStartKey=resp["LastEvaluatedKey"],
            )
            items += resp.get("Items", [])
        return [i for i in items if i.get("week") != "METADATA"]

    old_items = scan_by_name(old)
    new_items_before = scan_by_name(new)

    if not old_items:
        # 기존 닉네임 기록이 없고 신규 닉네임이 이미 존재하면 이미 변경 완료된 것으로 안내
        if new_items_before:
            raise HTTPException(
                status_code=409,
                detail={"code": "already_changed", "message": f"이미 '{new}'(으)로 수정한 닉네임입니다."},
            )
        # 둘 다 존재하지 않음 — 기존 닉네임 오입력
        raise HTTPException(
            status_code=404,
            detail={"code": "not_found", "message": f"'{old}' 닉네임의 존재 기록이 없습니다. 다시 확인해주세요."},
        )

    if not new_items_before:
        # 기존은 존재하나 신규 닉네임 기록이 없음 — 신규 닉네임 오입력
        raise HTTPException(
            status_code=404,
            detail={"code": "not_found", "message": f"'{new}' 닉네임의 존재 기록이 없습니다. 다시 확인해주세요."},
        )
    old_weeks = {i["week"] for i in old_items}
    new_weeks = {i["week"] for i in new_items_before}
    collision_weeks = sorted(old_weeks & new_weeks)
    if collision_weeks:
        pretty = ", ".join(get_week_display(w) for w in collision_weeks)
        raise HTTPException(
            status_code=409,
            detail=f"같은 주차에 두 닉네임이 모두 존재해 자동 변경할 수 없습니다 ({pretty}). 수동 확인이 필요합니다.",
        )

    # 1) 이름 변경 (조건부 업데이트로 경합 방지)
    for i in old_items:
        table.update_item(
            Key={"week": i["week"], "rank": int(i["rank"])},
            UpdateExpression="SET #n = :new",
            ConditionExpression="#n = :old",
            ExpressionAttributeNames={"#n": "name"},
            ExpressionAttributeValues={":new": new, ":old": old},
        )

    # 2) 벌금/상태 히스토리 인수 — 통합된 회원의 누적 상태를 최신 주차 레코드에 반영
    unified = scan_by_name(new)
    real = [i for i in unified if int(i.get("rank", 0)) > 0 and not i.get("is_ghost")]

    max_fine = max((int(i.get("fine_count", 0)) for i in unified), default=0)
    last_fines = [i.get("last_fine_week") for i in unified if i.get("last_fine_week")]
    last_fine = max(last_fines) if last_fines else None
    spec_downs = [i.get("spec_down_from_week") for i in unified if i.get("spec_down_from_week")]
    spec_down = min(spec_downs) if spec_downs else None
    exempt = sorted({w for i in unified for w in (i.get("fine_exempt_weeks") or [])})

    reconciled_week = None
    if real:
        latest_rec = max(real, key=lambda i: i["week"])
        expr_set, vals = [], {}
        if max_fine > int(latest_rec.get("fine_count", 0)):
            expr_set.append("fine_count = :fc"); vals[":fc"] = max_fine
        if last_fine and last_fine != latest_rec.get("last_fine_week"):
            expr_set.append("last_fine_week = :lfw"); vals[":lfw"] = last_fine
        if spec_down and not latest_rec.get("spec_down_from_week"):
            expr_set.append("spec_down_from_week = :sd"); vals[":sd"] = spec_down
        if exempt and exempt != sorted(latest_rec.get("fine_exempt_weeks") or []):
            expr_set.append("fine_exempt_weeks = :fe"); vals[":fe"] = exempt
        if expr_set:
            table.update_item(
                Key={"week": latest_rec["week"], "rank": int(latest_rec["rank"])},
                UpdateExpression="SET " + ", ".join(expr_set),
                ExpressionAttributeValues=vals,
            )
            reconciled_week = latest_rec["week"]

    _cache_clear()
    return {
        "old_name":      old,
        "new_name":      new,
        "updated_weeks": sorted(old_weeks),
        "updated_count": len(old_items),
        "fine_count":    max_fine,
        "reconciled_week": reconciled_week,
    }


@app.post("/api/fine-exempt/{week}/{name}")
def exempt_fine(week: str, name: str, _admin: str = Depends(require_editor)):
    """이번 주 벌금 면제 (신규 가입·부득이한 사유로 마감 임박 미참)
    - fine_exempt_weeks에 현재 주차 추가 (이번 주만 면제)
    - pending_weeks에서 현재 주차 제거 (다음 주 이월 방지)
    - fine_count 증가 없음
    """
    from boto3.dynamodb.conditions import Key, Attr

    resp = table.query(
        KeyConditionExpression=Key("week").eq(week) & Key("rank").gt(0),
        FilterExpression=Attr("name").eq(name)
    )
    items = resp.get("Items", [])
    if not items:
        raise HTTPException(status_code=404, detail="길드원을 찾을 수 없습니다.")

    member = items[0]
    exempt_weeks = list(member.get("fine_exempt_weeks") or [])
    if week not in exempt_weeks:
        exempt_weeks.append(week)
    pending = [p for p in (member.get("pending_weeks") or []) if p != week]

    table.update_item(
        Key={"week": week, "rank": int(member["rank"])},
        UpdateExpression=(
            "SET fine_exempt_weeks = :ew, pending_weeks = :pw, "
            "processed_by = :pb, processed_at = :pat, processed_action = :pact"
        ),
        ExpressionAttributeValues={
            ":ew": exempt_weeks,
            ":pw": pending,
            ":pb": _admin,
            ":pat": _kst_now_iso(),
            ":pact": "면제",
        },
    )
    _cache_clear()
    return {"name": name, "fine_exempt_weeks": exempt_weeks, "week": week}


@app.get("/api/leaderboards")
def get_leaderboards(naby_admin: str = Cookie(None)):
    """현 길드원 기준 리더보드
    - 공개: 평균 등수 TOP 5 + 점수 상승폭 TOP 5
    - 관리자 전용(인증 시 추가): 미참 횟수 / 점수 하락폭 / 불성실 의심 / 보약 효과 알림
    동률 시 닉네임 가나다순으로 정렬
    """
    from boto3.dynamodb.conditions import Attr

    admin = _verify_session(naby_admin) is not None
    cache_key = "leaderboards:admin" if admin else "leaderboards:public"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    latest = get_latest_week()

    # 모든 주차 레코드 scan (METADATA 제외, rank > 0)
    resp = table.scan(FilterExpression=Attr("rank").gt(0))
    items = resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = table.scan(
            FilterExpression=Attr("rank").gt(0),
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
        items.extend(resp.get("Items", []))

    # 회원별 rank 누적 + 회원별 주차→score 매핑 + 최신 주차 회원 식별
    by_name: dict[str, list[int]] = defaultdict(list)
    score_by_name_week: dict[str, dict[str, int]] = defaultdict(dict)
    latest_members: dict[str, dict] = {}
    weeks_set: set[str] = set()
    for i in items:
        wk = i.get("week")
        if wk == "METADATA":
            continue
        if i.get("is_ghost"):
            continue  # 벌금 이월용 자리표시 — 리더보드/평균등수 계산 제외
        name = i.get("name")
        if not name:
            continue
        weeks_set.add(wk)
        by_name[name].append(int(i["rank"]))
        score_by_name_week[name][wk] = int(i.get("score", 0))
        if wk == latest:
            latest_members[name] = i

    # 직전 주차 식별 (정렬된 주차 목록의 latest 바로 앞)
    sorted_weeks = sorted(weeks_set)
    prev_week: str | None = None
    if latest in sorted_weeks:
        idx = sorted_weeks.index(latest)
        if idx > 0:
            prev_week = sorted_weeks[idx - 1]

    # 평균 등수 TOP 5 (현 길드원만 대상)
    avg_list: list[dict] = []
    for name, ranks in by_name.items():
        if name not in latest_members:
            continue
        avg = sum(ranks) / len(ranks)
        avg_list.append({
            "name": name,
            "job":  latest_members[name].get("job", ""),
            "avg_rank": round(avg, 2),
            "weeks": len(ranks),
        })
    avg_list.sort(key=lambda x: (x["avg_rank"], x["name"]))
    top_avg = avg_list[:10]

    # 누적 납부 횟수 TOP 5 (현 길드원, fine_count > 0)
    fine_list: list[dict] = []
    for name, m in latest_members.items():
        fc = int(m.get("fine_count", 0))
        if fc <= 0:
            continue
        fine_list.append({
            "name": name,
            "job":  m.get("job", ""),
            "fine_count": fc,
        })
    fine_list.sort(key=lambda x: (-x["fine_count"], x["name"]))
    top_fine = fine_list[:10]

    # 상승폭 / 하락폭 / 불성실 의심 — 공통 헬퍼 사용(detect_outliers_trailing,
    # find_latest_consecutive_outlier_group). 상수도 모듈 레벨에 통일.

    # METADATA 조회 — 길드 baseline (읽기 경로만 유지, 현재 미설정)
    meta_resp = table.get_item(Key={"week": "METADATA", "rank": 0}).get("Item") or {}
    guild_baseline_from = meta_resp.get("guild_baseline_from_week") or ""

    delta_list: list[dict] = []

    for name, m in latest_members.items():
        weekly = score_by_name_week.get(name, {})
        # 회원의 effective_from = max(spec_down, guild_baseline)
        member_sd = m.get("spec_down_from_week") or ""
        effective_from = max(member_sd, guild_baseline_from)

        # 참여 주차만 (score > 0) AND baseline 이상
        participating = [
            (w, s) for w, s in weekly.items()
            if s > 0 and w >= effective_from
        ]
        if len(participating) < MIN_PARTICIPATION:
            continue

        # 이상치를 제외한 본인 평균 — 상승/하락 리더보드의 '평균 대비' 표시에 쓴다
        outlier_weeks_set, _ = detect_outliers_trailing(participating)
        clean_pairs = [(w, s) for w, s in participating if w not in outlier_weeks_set]
        clean_mean = (
            sum(s for _, s in clean_pairs) / len(clean_pairs)
            if clean_pairs
            else sum(s for _, s in participating) / len(participating)
        )

        curr = int(m.get("score", 0))

        # 상승/하락 분석: 이번 주 참여 (이상치 회원도 포함 — 사용자 결정)
        #
        # 순위 기준은 wow_delta(전주 대비). 이전에는 avg_delta(본인 평균 대비)로
        # 정렬했는데, 꾸준히 성장해 평균이 낮게 깔린 회원이 이번 주에 거의 안 올라도
        # 계속 상위에 남는 문제가 있었다. (예: 이번 주 +4,407 인데 평균 대비로는
        # +49,560 이라 1위) avg_delta 는 참고용으로 함께 내려준다.
        if curr > 0:
            mode, basis_week, gap_weeks = pick_delta_basis(
                weekly, prev_week, latest, sorted_weeks
            )
            rejoined = mode == "rejoin"
            basis_score, basis_n = 0, 0
            if mode == "prev":
                basis_score = int(weekly.get(basis_week, 0))
            elif rejoined:
                # 복귀 전 실력 = 마지막으로 뛴 주차까지의 평균(이상치 제외).
                past = [(w, s) for w, s in participating if w < latest]
                ow, _ = detect_outliers_trailing(past)
                clean_past = [s for w, s in past if w not in ow] or [s for _, s in past]
                basis_score = round(sum(clean_past) / len(clean_past))
                basis_n = len(clean_past)

            delta_list.append({
                "name":         name,
                "job":          m.get("job", ""),
                "curr_score":   curr,
                "prev_score":   int(basis_score),
                # 비교 대상이 없으면(미참 등) 상승폭을 계산할 수 없다 → 순위에서 제외
                "delta":        int(curr - basis_score) if basis_score > 0 else None,
                "avg_delta":    int(curr - clean_mean),
                # 복귀 회원은 전주가 아니라 '복귀 전 평균' 과 비교한 값이다.
                # 화면에서 그 사실을 밝힐 수 있도록 기준을 같이 내려준다.
                "basis_week":   basis_week if rejoined else None,
                "basis_week_display": get_week_display(basis_week) if rejoined else None,
                "basis_score":  int(basis_score) if rejoined else None,
                "basis_weeks":  basis_n if rejoined else 0,
                "gap_weeks":    gap_weeks if rejoined else 0,
            })

    # delta 가 None(전주 미참)인 회원은 상승/하락 순위에서 제외
    ranked_delta = [d for d in delta_list if d["delta"] is not None]
    rise_top5 = sorted(ranked_delta, key=lambda x: (-x["delta"], x["name"]))[:10]
    drop_top5 = sorted(ranked_delta, key=lambda x: (x["delta"], x["name"]))[:10]

    # 무기 마크(weapon_tier) 일괄 주입 — 리더보드 각 행에 회원의 착용 무기 등급 부여
    _wtier = {name: m.get("weapon_tier") for name, m in latest_members.items()}
    for _row in (*top_avg, *top_fine, *rise_top5, *drop_top5):
        _row["weapon_tier"] = _wtier.get(_row["name"])
    # 공개 응답: 평균 등수 + 상승폭만
    result = {
        "avg_rank_top3": top_avg,
        "rise_top5":     rise_top5,
    }
    # 관리자 전용: 미참 횟수 / 하락폭 / 의심 명단
    if admin:
        result["fine_top3"]    = top_fine
        result["drop_top5"]    = drop_top5

    _cache_set(cache_key, result)
    return result


# ── 불성실 참여 탐지 (베타) ────────────────────────────────────────
# 버전 이력. 최신 항목이 현재 적용값이다.
# 새 패치를 낼 때는 이 목록 맨 앞에 항목을 추가한다.
# threshold_since 는 임계값이 마지막으로 산출된 시점. 임계값을 건드리지 않은
# 패치에서는 그대로 승계해, 배너가 재산출된 것처럼 보이지 않게 한다.
DETECTION_VERSIONS = [
    {
        "version": "v1.3",
        "date": "2026-08-13",
        "threshold": 0.15,
        "threshold_since": "2026-08-03",
        "trail_weeks": 3,
        "min_history": 3,
        "title": "기준선 빗장 도입 — 스펙이 안 떨어지면 기대치도 안 내려감",
    },
    {
        "version": "v1.2",
        "date": "2026-08-07",
        "threshold": 0.15,
        "threshold_since": "2026-08-03",
        "trail_weeks": 3,
        "min_history": 3,
        "title": "스펙 환산 전면 개편 — 곱연산 데미지 지수·최강 프리셋 세트효과",
    },
    {
        "version": "v1.1",
        "date": "2026-08-04",
        "threshold": 0.15,
        "threshold_since": "2026-08-03",
        "trail_weeks": 3,
        "min_history": 3,
        "title": "장비 기반 스펙 다운 감지 도입 및 개인 기준선 인정",
    },
    {
        "version": "v1.0",
        "date": "2026-08-03",
        "threshold": 0.15,
        "threshold_since": "2026-08-03",
        "trail_weeks": 3,
        "min_history": 3,
        "title": "환경 보정 방식 도입 및 임계값 -15% 산출",
    },
]
DETECTION_CURRENT = DETECTION_VERSIONS[0]

# 데미지 지수가 이 비율 이상 하락하면 스펙 다운으로 본다.
# v1.2 곱연산 데미지 지수는 스펙 미변경 회원이 정확히 0%, 실제 하향은 -20~50%로
# 크게 벌어져(실측), -5%면 정상 변동과 확실히 구분된다.
SPEC_DROP_THRESHOLD = 0.05

# v1.3 기준선 빗장(래칫).
# 기대치의 기준선(추세)이 본인 점수를 따라 내려가면, 낮춰 친 사람이 2~3주 만에
# 그 낮은 점수를 '새 정상'으로 만들어 탐지를 빠져나간다(기조 오염).
# 그래서 스펙이 실제로 떨어졌을 때만 기준선이 내려가도록 잠근다.
#   · 비교 대상은 직전 주가 아니라 '기준 스펙(관측된 최고 스펙)'이다.
#     직전 주와만 비교하면 매주 조금씩 파는 경우를 놓친다.
#   · 해제 후에는 추세가 새 수준을 흡수할 때까지 TRAIL 주간 자유 하강을 허용한다.
#     이 유예가 없으면 처분 직후 2~3주간 억울하게 탐지된다.
#   · 스펙 이력이 있는 주차부터만 적용한다(그 이전은 스펙 하락을 확인할 수 없음).
RATCHET_GRACE_WEEKS = 3


@app.get("/api/detection")
def get_detection(_admin: str = Depends(require_admin)):
    """불성실 참여 탐지 (베타).

    길드 전체 변동(환경 요인)을 상쇄하고, 개인만 이탈한 정도를 본다.

        환경 변동률 = median(전 회원의 이번주 / 직전 추세)
        개인 기대치 = 본인 추세 x 환경 변동률
        이탈률      = (실제 - 기대치) / 기대치

    이탈률이 임계값 아래면 탐지한다. 상습성은 필터가 아니라 표시 정보로,
    1회여도 탐지하되 누적 횟수를 함께 보여준다.
    """
    from boto3.dynamodb.conditions import Attr

    cache_key = "detection"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    cfg = DETECTION_CURRENT
    THRESHOLD = cfg["threshold"]
    TRAIL = cfg["trail_weeks"]
    MIN_HIST = cfg["min_history"]

    resp = table.scan(FilterExpression=Attr("rank").gt(0))
    items = resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = table.scan(
            FilterExpression=Attr("rank").gt(0),
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
        items.extend(resp.get("Items", []))

    score_by_name: dict[str, dict[str, int]] = defaultdict(dict)
    spec_by_name: dict[str, dict[str, dict]] = defaultdict(dict)
    latest_members: dict[str, dict] = {}
    weeks_set: set[str] = set()
    latest = get_latest_week()
    for i in items:
        wk = i.get("week")
        if wk == "METADATA" or i.get("is_ghost"):
            continue
        name = i.get("name")
        if not name:
            continue
        weeks_set.add(wk)
        score_by_name[name][wk] = int(i.get("score", 0))
        if i.get("spec_score"):
            spec_by_name[name][wk] = {
                "score": int(i.get("spec_score") or 0),
                "items": int(i.get("spec_items") or 0),
            }
        if wk == latest:
            latest_members[name] = i

    weeks = sorted(weeks_set)

    meta_resp = table.get_item(Key={"week": "METADATA", "rank": 0}).get("Item") or {}
    guild_baseline = meta_resp.get("guild_baseline_from_week") or ""

    def effective_from(member: dict) -> str:
        return max(member.get("spec_down_from_week") or "", guild_baseline)

    def trend_at(name: str, wi: int, floor: str) -> float | None:
        """직전 TRAIL주 중 참여(>0)한 주차의 평균. 2주 미만이면 None."""
        vals = [
            score_by_name[name][weeks[j]]
            for j in range(max(0, wi - TRAIL), wi)
            if weeks[j] in score_by_name[name]
            and score_by_name[name][weeks[j]] > 0
            and weeks[j] >= floor
        ]
        return statistics.mean(vals) if len(vals) >= 2 else None

    def baseline_at(name: str, wi: int, floor: str) -> float | None:
        """기대치의 기준선. 추세를 쓰되 스펙이 안 떨어졌으면 내려가지 않는다.

        주차를 앞에서부터 훑으며 기준선을 이월한다.
          · 기준 스펙(관측 최고) 대비 SPEC_DROP_THRESHOLD 이상 하락 → 빗장 해제.
            이후 RATCHET_GRACE_WEEKS 주간은 추세를 그대로 따라간다(새 수준 흡수).
          · 그 외에는 max(추세, 직전 기준선) — 즉 내려가지 않는다.
        스펙 기록이 없는 구간에서는 하락을 확인할 수 없으므로 빗장을 걸지 않는다.
        """
        base: float | None = None
        ref_spec: float | None = None
        grace_until = -1          # 이 인덱스 미만이면 자유 하강
        ratchet_on = False        # 스펙 관측이 시작된 뒤부터 잠근다

        for j in range(0, wi + 1):
            wk_j = weeks[j]
            if wk_j < floor:
                continue
            tr = trend_at(name, j, floor)
            if tr is None:
                continue

            sp = (spec_by_name.get(name, {}).get(wk_j) or {}).get("score") or 0
            if sp > 0:
                if ref_spec is None:
                    # 첫 스펙 관측 = 빗장 가동 시점. 그 이전 기준선은 버린다.
                    # 스펙을 못 보던 구간의 고점을 끌고 오면, 이미 장비를 처분한
                    # 회원까지 소급 탐지된다(실측: 고갓 5월 처분 건).
                    # 가동 직후에도 추세가 현 수준을 흡수하도록 유예를 준다.
                    ref_spec = sp
                    ratchet_on = True
                    grace_until = j + RATCHET_GRACE_WEEKS
                    base = tr
                    continue
                if sp <= ref_spec * (1 - SPEC_DROP_THRESHOLD):
                    grace_until = j + RATCHET_GRACE_WEEKS   # 해제 + 유예
                    ref_spec = sp
                elif sp > ref_spec:
                    ref_spec = sp              # 기준 스펙은 위로만 갱신

            if base is None or not ratchet_on or j < grace_until:
                base = tr                      # 초기 · 스펙 미관측 · 유예 중
            else:
                base = max(tr, base)           # 빗장: 내려가지 않음
        return base

    def history_count(name: str, wi: int, floor: str) -> int:
        return sum(
            1
            for j in range(0, wi)
            if weeks[j] in score_by_name[name]
            and score_by_name[name][weeks[j]] > 0
            and weeks[j] >= floor
        )

    def detect_week(wi: int) -> tuple[float, list[dict]]:
        """해당 주차의 (환경 변동률, 탐지 목록)."""
        wk = weeks[wi]
        ratios: list[float] = []
        cands: list[tuple[str, int, float]] = []
        for name, weekly in score_by_name.items():
            score = weekly.get(wk, 0)
            if score <= 0:                      # 미참은 벌금 체계가 별도로 다룸
                continue
            member = latest_members.get(name) or {}
            floor = effective_from(member)
            if wk < floor:
                continue
            if history_count(name, wi, floor) < MIN_HIST:
                continue                        # 비교 기준이 없는 신규 등은 판정 보류
            tr = trend_at(name, wi, floor)
            if not tr:
                continue
            # 환경 변동률은 '실제 최근 성적' 기준이어야 한다. 기준선(정책값)이
            # 아니라 추세로 계산해야 그 주 길드 분위기를 왜곡 없이 잡는다.
            ratios.append(score / tr)
            base = baseline_at(name, wi, floor) or tr
            cands.append((name, score, tr, base))

        if len(ratios) < 10:                    # 표본이 적으면 환경 추정 불가
            return 1.0, []

        env = statistics.median(ratios)
        hits: list[dict] = []
        for name, score, tr, base in cands:
            expected = base * env
            if expected <= 0:
                continue
            dev = (score - expected) / expected
            if dev < -THRESHOLD:
                hits.append({
                    "name": name,
                    "score": score,
                    "trend": int(tr),
                    "baseline": int(base),
                    "ratcheted": bool(base > tr * 1.01),
                    "expected": int(expected),
                    "deviation_pct": round(dev * 100, 1),
                })
        return env, hits

    def spec_tag(name: str, wi: int) -> dict | None:
        """장비 스펙 변화로 수로 점수 하락이 설명되는지 판정.

        스펙이 낮아졌다면 수로 점수 하락은 당연한 결과이므로 불성실로 보지 않는다.
        장비 수가 줄어든 경우는 강화를 위한 임시 탈착일 수 있어 판정을 보류한다.
        """
        wk = weeks[wi]
        cur = spec_by_name.get(name, {}).get(wk)
        if not cur:
            return None
        # 직전에 스펙이 기록된 주차와 비교
        prev = None
        for j in range(wi - 1, -1, -1):
            p = spec_by_name.get(name, {}).get(weeks[j])
            if p:
                prev = p
                break
        if not prev or prev["score"] <= 0:
            return None

        if cur["items"] < prev["items"]:
            return {
                "tag": "장비 미착용",
                "detail": f"장비 {prev['items']}개 → {cur['items']}개. "
                          f"강화를 위한 일시 탈착일 수 있어 판정을 보류합니다.",
                "spec_change_pct": round((cur["score"] / prev["score"] - 1) * 100, 1),
            }

        change = (cur["score"] - prev["score"]) / prev["score"]
        if change <= -SPEC_DROP_THRESHOLD:
            return {
                "tag": "스펙 다운 감지",
                "detail": f"데미지 지수 {prev['score']:,} → {cur['score']:,} "
                          f"({change*100:+.1f}%). 점수 하락이 스펙 변화로 설명됩니다.",
                "spec_change_pct": round(change * 100, 1),
            }
        return None

    latest_idx = weeks.index(latest)
    env_ratio, current_hits = detect_week(latest_idx)

    # 누적 탐지 횟수 — 과거 전 주차에 동일 규칙 적용.
    # 스펙 다운 인정으로 기준선이 올라간 회원은 그 이전 주차가 판정에서 빠지므로,
    # 인정 시점에 동결해 둔 횟수(spec_down_prior_count)를 더해 이력을 보존한다.
    prior_counts = {
        n: int(m.get("spec_down_prior_count") or 0) for n, m in latest_members.items()
    }
    total_counts: dict[str, int] = defaultdict(int)
    for wi in range(1, len(weeks)):
        _, hits = detect_week(wi)
        for h in hits:
            total_counts[h["name"]] += 1

    def cumulative(name: str) -> int:
        return total_counts.get(name, 0) + prior_counts.get(name, 0)

    # 태그 판정 — 스펙 변화로 설명되면 불성실 의심에서 제외한다
    for h in current_hits:
        m = latest_members.get(h["name"]) or {}
        h["job"] = m.get("job", "")
        h["detected_count"] = cumulative(h["name"])
        st = spec_tag(h["name"], latest_idx)
        if st:
            h["tag"] = st["tag"]
            h["tag_detail"] = st["detail"]
            h["spec_change_pct"] = st["spec_change_pct"]
        else:
            h["tag"] = "불성실 참여 의심"
            h["tag_detail"] = ""
            h["spec_change_pct"] = None
    current_hits.sort(key=lambda x: x["deviation_pct"])

    # 누적 탐지 횟수 TOP 10 — 이번 주 탐지 여부와 무관하게 현 길드원 전체를 본다.
    # 상습성은 탐지 필터가 아니라 참고 정보이므로 순위로만 제시한다.
    suspect_rank = sorted(
        (
            {
                "name": n,
                "job": m.get("job", ""),
                "count": cumulative(n),
                "detected_now": any(h["name"] == n for h in current_hits),
            }
            for n, m in latest_members.items()
            if cumulative(n) > 0
        ),
        key=lambda x: (-x["count"], x["name"]),
    )[:10]

    # 이번 주차에 스펙 다운으로 인정 처리된 회원 — 취소(되돌리기) 대상.
    # 인정과 동시에 탐지 목록에서 빠지므로 여기서 따로 노출해야 손댈 수 있다.
    confirmed: list[dict] = []
    for name, m in latest_members.items():
        if (m.get("spec_down_from_week") or "") != latest:
            continue
        st = spec_tag(name, latest_idx)
        confirmed.append({
            "name": name,
            "job": m.get("job", ""),
            "score": int(m.get("score", 0)),
            "detected_count": cumulative(name),
            "spec_change_pct": st["spec_change_pct"] if st else None,
        })
    confirmed.sort(key=lambda x: -x["score"])

    result = {
        "week": latest,
        "week_display": get_week_display(latest),
        "version": cfg["version"],
        "version_date": cfg["date"],
        "threshold_pct": round(THRESHOLD * 100, 1),
        "threshold_since": cfg["threshold_since"],
        "trail_weeks": TRAIL,
        "min_history": MIN_HIST,
        "env_shift_pct": round((env_ratio - 1) * 100, 1),
        "detected": current_hits,
        "detected_count": len(current_hits),
        "spec_down_confirmed": confirmed,
        "suspect_rank": suspect_rank,
        "evaluated_count": sum(
            1 for n, w in score_by_name.items() if w.get(latest, 0) > 0
        ),
        # 스펙 수집이 안 된 주차는 태그가 전부 '불성실 참여 의심'으로 떨어진다.
        # 조용히 성능이 낮아지는 상태이므로 화면에 노출해 확인 가능하게 한다.
        "spec_collected": sum(1 for n in spec_by_name if latest in spec_by_name[n]),
    }
    _cache_set(cache_key, result)
    return result


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.post("/api/login")
def login(response: Response, payload: dict = Body(...)):
    """관리자 로그인 — 닉네임(아이디) + 비밀번호 검증 후 세션 쿠키 발급"""
    username = unicodedata.normalize("NFC", (payload.get("username") or "").strip())
    password = payload.get("password") or ""
    if username not in ALL_LOGIN_NAMES or not _check_password(password, username):
        raise HTTPException(status_code=401, detail="아이디 또는 비밀번호가 올바르지 않습니다.")
    token = _make_session_token(username)
    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        max_age=SESSION_MAX_AGE,
        httponly=True,
        samesite="lax",
        secure=COOKIE_SECURE,
    )
    return {"ok": True, "username": username,
            "role": "viewer" if username in VIEWER_NAMES else "editor"}


@app.get("/api/me")
def get_me(naby_admin: str = Cookie(None)):
    """현재 로그인 계정과 권한. 화면에서 변경 버튼 노출 여부를 정하는 데 쓴다."""
    username = _verify_session(naby_admin)
    if username is None:
        return {"logged_in": False}
    return {
        "logged_in": True,
        "username": username,
        "role": "viewer" if username in VIEWER_NAMES else "editor",
        "can_edit": username not in VIEWER_NAMES,
    }


@app.post("/api/logout")
def logout(response: Response):
    response.delete_cookie(SESSION_COOKIE)
    return {"ok": True}


@app.get("/api/auth-status")
def auth_status(naby_admin: str = Cookie(None)):
    """현재 세션의 관리자 여부 반환 (프론트엔드 분기용)"""
    username = _verify_session(naby_admin)
    return {
        "is_admin": username is not None,
        "username": username,
        # 열람 전용 계정은 변경 버튼을 감춘다. 실제 차단은 서버(require_editor)에서 한다.
        "can_edit": username is not None and username not in VIEWER_NAMES,
    }


# ── 간부 메모 ────────────────────────────────────────────────────
def _memo_roster() -> set[str]:
    """멘션 대상 닉 집합 — 최신 주차 길드원."""
    try:
        return {m["name"] for m in get_members(get_latest_week())}
    except Exception:
        return set()


def _extract_mentions(body: str, roster: set[str]) -> list[str]:
    """본문의 @닉네임 을 명단과 대조해 추출한다.

    메이플 닉에는 공백이 없으므로 @ 뒤 공백 전까지를 후보로 보고,
    그 후보의 접두어 중 명단에 있는 **가장 긴 것**을 고른다.
    (곰쑨 / 곰쑨이 처럼 한쪽이 다른 쪽의 접두어인 경우를 바르게 가른다.)
    """
    import re
    found: list[str] = []
    for m in re.finditer(r"@([^\s@]{1,20})", body or ""):
        tok = m.group(1)
        best = None
        for n in roster:
            if tok.startswith(n) and (best is None or len(n) > len(best)):
                best = n
        if best and best not in found:
            found.append(best)
    return found


@app.get("/api/memo/members")
def memo_members(_admin: str = Depends(require_admin)):
    """멘션 자동완성용 길드원 닉 목록 (최신 주차)."""
    return {"members": sorted(_memo_roster())}


@app.get("/api/memos")
def list_memos(_admin: str = Depends(require_admin)):
    from boto3.dynamodb.conditions import Key
    resp = memo_table.query(
        KeyConditionExpression=Key("pk").eq(MEMO_PK),
        ScanIndexForward=False,          # 최신순
        Limit=MEMO_LIST_LIMIT,
    )
    memos = [
        {
            "id": int(i["created_at"]),
            "body": i.get("body", ""),
            "author": i.get("author", ""),
            "mentions": list(i.get("mentions") or []),
            "edited_at": int(i["edited_at"]) if i.get("edited_at") else None,
            "edited_by": i.get("edited_by"),
            "edit_count": len(i.get("revisions") or []),
        }
        for i in resp.get("Items", [])
    ]
    return {"memos": memos}


def _split_names(text: str) -> list[str]:
    """어떻게 적든 닉 목록으로 읽는다. 번호 → 줄바꿈/쉼표 → 공백 순으로 시도."""
    import re

    def pick(parts):
        return [p for p in (s.strip() for s in parts) if p]

    names = pick(re.split(r"(?:^|\s)\d{1,3}[.)]\s*", text))
    if len(names) < 2:
        names = pick(re.split(r"[\n,、·]+", text))
    if len(names) < 2:
        names = pick(re.split(r"\s+", text))

    out: list[str] = []
    for nm in names:
        nm = re.sub(r"^[-–—*]\s*", "", nm).strip()
        if nm and nm not in out:
            out.append(nm)
    return out


def _parse_waitlist_command(body: str) -> list[str] | None:
    """'@대기자 닉 닉 …' 이면 닉 목록을, 아니면 None."""
    if not body.startswith(WAIT_CMD):
        return None
    rest = body[len(WAIT_CMD):]
    # '@대기자' 바로 뒤에 글자가 붙어 있으면 다른 멘션이다 (@대기자들 …)
    if rest and not rest[0].isspace():
        return None
    return _split_names(rest.strip())


def _waitlist_rows() -> list[dict]:
    from boto3.dynamodb.conditions import Key
    resp = memo_table.query(
        KeyConditionExpression=Key("pk").eq(WAIT_PK),
        ScanIndexForward=True,            # 들어온 순서대로
        Limit=WAIT_MAX,
    )
    return [
        {"id": int(i["created_at"]), "name": i.get("name", ""), "by": i.get("added_by", "")}
        for i in resp.get("Items", [])
    ]


def _waitlist_add(names: list[str], admin: str) -> list[str]:
    """이미 있는 이름은 건너뛴다. 실제로 추가된 이름만 돌려준다."""
    have = {r["name"] for r in _waitlist_rows()}
    added: list[str] = []
    now = int(time.time() * 1000)
    for k, nm in enumerate(names):
        if nm in have or len(nm) > 40:
            continue
        have.add(nm)
        memo_table.put_item(Item={
            "pk": WAIT_PK,
            "created_at": now + k,        # 정렬키 충돌 방지
            "name": nm,
            "added_by": admin,
        })
        added.append(nm)
    return added


@app.get("/api/waitlist")
def list_waitlist(_admin: str = Depends(require_admin)):
    return {"waitlist": _waitlist_rows()}


@app.post("/api/waitlist")
def add_waitlist(payload: dict = Body(...), admin: str = Depends(require_editor)):
    raw = payload.get("names")
    names = raw if isinstance(raw, list) else _split_names(str(raw or ""))
    names = [unicodedata.normalize("NFC", str(n)).strip() for n in names]
    names = [n for n in names if n]
    if not names:
        raise HTTPException(status_code=400, detail="닉네임을 입력해주세요.")
    return {"added": _waitlist_add(names, admin), "waitlist": _waitlist_rows()}


@app.delete("/api/waitlist/{entry_id}")
def delete_waitlist(entry_id: int, _admin: str = Depends(require_editor)):
    memo_table.delete_item(Key={"pk": WAIT_PK, "created_at": entry_id})
    return {"ok": True}


@app.post("/api/memos")
def create_memo(payload: dict = Body(...), admin: str = Depends(require_editor)):
    body = unicodedata.normalize("NFC", (payload.get("body") or "")).strip()
    if not body:
        raise HTTPException(status_code=400, detail="내용을 입력해주세요.")
    if len(body) > MEMO_MAX_LEN:
        raise HTTPException(status_code=400, detail=f"{MEMO_MAX_LEN}자까지 입력할 수 있습니다.")

    # '@대기자 …' 는 메모로 남기지 않고 대기자 명단으로 보낸다.
    wait_names = _parse_waitlist_command(body)
    if wait_names is not None:
        if not wait_names:
            raise HTTPException(status_code=400, detail="@대기자 뒤에 닉네임을 적어주세요.")
        added = _waitlist_add(wait_names, admin)
        return {"waitlist": True, "added": added,
                "skipped": [n for n in wait_names if n not in added]}

    mentions = _extract_mentions(body, _memo_roster())
    created = int(time.time() * 1000)
    memo_table.put_item(Item={
        "pk": MEMO_PK,
        "created_at": created,
        "body": body,
        "author": admin,
        "mentions": mentions,
    })
    return {"id": created, "body": body, "author": admin, "mentions": mentions}


def _memo_item(memo_id: int) -> dict:
    item = memo_table.get_item(Key={"pk": MEMO_PK, "created_at": memo_id}).get("Item")
    if not item:
        raise HTTPException(status_code=404, detail="이미 삭제된 메모입니다.")
    return item


def _memo_timeline(item: dict) -> list[dict]:
    """작성 → 수정 … → 현재 순서의 전체 이력.

    revisions 에는 '교체되기 전의 판'이 쌓여 있다. 맨 앞이 원본(작성)이고,
    현재 내용은 저장돼 있지 않으므로 마지막에 붙여서 완성한다.
    """
    revisions = item.get("revisions") or []
    entries = [
        {"at": int(r["at"]), "by": r.get("by", ""), "body": r.get("body", "")}
        for r in revisions
    ]
    if not revisions and item.get("edited_at"):
        # 이력 기능 추가 전에 고쳐진 메모 — 원본 내용이 남아 있지 않다.
        entries.append({"at": int(item["created_at"]), "by": item.get("author", ""),
                        "body": None, "missing": True})
    entries.append({
        "at": int(item["edited_at"]) if item.get("edited_at") else int(item["created_at"]),
        "by": item.get("edited_by") or item.get("author", ""),
        "body": item.get("body", ""),
    })
    for i, e in enumerate(entries):
        e.setdefault("missing", False)
        e["kind"] = "작성" if i == 0 else "수정"
        e["current"] = (i == len(entries) - 1)
    return entries


@app.get("/api/memos/{memo_id}/history")
def memo_history(memo_id: int, _admin: str = Depends(require_admin)):
    """누가 언제 어떤 내용으로 바꿨는지. 오래된 순."""
    item = _memo_item(memo_id)
    return {"id": memo_id, "author": item.get("author", ""),
            "created_at": int(item["created_at"]),
            "history": _memo_timeline(item)}


@app.put("/api/memos/{memo_id}")
def update_memo(memo_id: int, payload: dict = Body(...), admin: str = Depends(require_editor)):
    """간부 공용 게시판이므로 누가 쓴 메모든 고칠 수 있다. 누가 고쳤는지는 남긴다."""
    from botocore.exceptions import ClientError

    body = unicodedata.normalize("NFC", (payload.get("body") or "")).strip()
    if not body:
        raise HTTPException(status_code=400, detail="내용을 입력해주세요.")
    if len(body) > MEMO_MAX_LEN:
        raise HTTPException(status_code=400, detail=f"{MEMO_MAX_LEN}자까지 입력할 수 있습니다.")

    item = _memo_item(memo_id)
    prev_body = item.get("body", "")
    if prev_body == body:
        return {"id": memo_id, "body": body, "mentions": list(item.get("mentions") or []),
                "edited_at": int(item["edited_at"]) if item.get("edited_at") else None,
                "edited_by": item.get("edited_by"), "unchanged": True}

    # 교체되는 판을 이력에 쌓는다. 그 판을 쓴 사람은 직전 수정자(없으면 작성자).
    revisions = list(item.get("revisions") or [])
    revisions.append({
        "at": int(item["edited_at"]) if item.get("edited_at") else int(item["created_at"]),
        "by": item.get("edited_by") or item.get("author", ""),
        "body": prev_body,
    })
    revisions = revisions[-MEMO_MAX_REVISIONS:]

    mentions = _extract_mentions(body, _memo_roster())
    edited = int(time.time() * 1000)
    try:
        memo_table.update_item(
            Key={"pk": MEMO_PK, "created_at": memo_id},
            # body 는 DynamoDB 예약어라 이름을 치환해서 쓴다.
            UpdateExpression=("SET #b = :b, mentions = :m, edited_at = :e, "
                              "edited_by = :u, revisions = :r"),
            ExpressionAttributeNames={"#b": "body"},
            ExpressionAttributeValues={":b": body, ":m": mentions, ":e": edited,
                                       ":u": admin, ":r": revisions, ":prev": prev_body},
            # 읽은 뒤 남이 먼저 고쳤다면 그 수정을 덮어쓰지 않는다.
            ConditionExpression="attribute_exists(created_at) AND #b = :prev",
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise HTTPException(
                status_code=409,
                detail="다른 사람이 먼저 수정했거나 삭제된 메모입니다. 새로고침 후 다시 시도해주세요.",
            )
        raise

    return {"id": memo_id, "body": body, "mentions": mentions,
            "edited_at": edited, "edited_by": admin}


@app.delete("/api/memos/{memo_id}")
def delete_memo(memo_id: int, _admin: str = Depends(require_editor)):
    """간부 공용 게시판이므로 누가 쓴 메모든 삭제할 수 있다."""
    memo_table.delete_item(Key={"pk": MEMO_PK, "created_at": memo_id})
    return {"ok": True}


# ── 보스 파티 스케줄러 (공개) ──────────────────────────────────────
# 로그인 없이 누구나 등록한다. 수정·삭제는 등록 때 정한 비밀번호로만 가능하다.
# 간부 메모 테이블의 별도 파티션을 쓴다(메모·대기자 목록은 pk 로 query 하므로 섞이지 않음).
BOSS_PK = "BOSS_PARTY"
BOSS_PARTY_MAX = 300            # 전체 등록 상한 (공개 쓰기 남용 방지)
BOSS_PARTY_MAX_MEMBERS = 6
BOSS_NOTE_MAX = 100
BOSS_PW_MIN = 4
BOSS_PW_ITER = 100_000

# 보스 키 → (표시 이름, 난이도 목록). 이미지는 static/bosses/{키}.png
BOSSES: dict[str, tuple[str, list[str]]] = {
    "suu":       ("스우",            ["노멀", "하드", "익스트림"]),
    "damien":    ("데미안",          ["노멀", "하드"]),
    "slime":     ("가디언 엔젤 슬라임", ["노멀", "카오스"]),
    "lucid":     ("루시드",          ["이지", "노멀", "하드"]),
    "will":      ("윌",              ["이지", "노멀", "하드"]),
    "dusk":      ("더스크",          ["노멀", "카오스"]),
    "jinhilla":  ("진 힐라",         ["노멀", "하드"]),
    "darknell":  ("듄켈",            ["노멀", "하드"]),
    "blackmage": ("검은 마법사",      ["하드", "익스트림"]),
    "seren":     ("선택받은 세렌",    ["노멀", "하드", "익스트림"]),
    "kalos":     ("감시자 칼로스",    ["이지", "노멀", "카오스", "익스트림"]),
    "adversary": ("최초의 대적자",    ["이지", "노멀", "하드", "익스트림"]),
    "kaling":    ("카링",            ["이지", "노멀", "하드", "익스트림"]),
    "limbo":     ("림보",            ["노멀", "하드"]),
    "baldrix":   ("발드릭스",         ["노멀", "하드"]),
}

# 비밀번호 대입 방지 — 파티별 실패 횟수 (프로세스 메모리, 재시작 시 초기화)
_BOSS_PW_FAILS: dict[int, list[float]] = defaultdict(list)
_BOSS_PW_FAIL_LIMIT = 10
_BOSS_PW_FAIL_WINDOW = 600      # 초


def _boss_hash_pw(pw: str, salt: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", pw.encode("utf-8"), bytes.fromhex(salt), BOSS_PW_ITER).hex()


def _boss_now() -> str:
    """KST 'YYYY-MM-DD HH:MM' — 파티 시작 시각과 문자열로 비교한다."""
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M")


def _boss_validate(payload: dict, require_future: bool = True) -> dict:
    """입력 검증 후 저장할 필드만 돌려준다."""
    boss = str(payload.get("boss") or "")
    if boss not in BOSSES:
        raise HTTPException(status_code=400, detail="보스를 선택해주세요.")
    diff = str(payload.get("difficulty") or "")
    if diff not in BOSSES[boss][1]:
        raise HTTPException(status_code=400, detail="난이도를 선택해주세요.")

    date = str(payload.get("date") or "")
    tm = str(payload.get("time") or "")
    try:
        datetime.strptime(date, "%Y-%m-%d")
        datetime.strptime(tm, "%H:%M")
    except ValueError:
        raise HTTPException(status_code=400, detail="날짜와 시간을 확인해주세요.")
    if require_future and f"{date} {tm}" <= _boss_now():
        raise HTTPException(status_code=400, detail="이미 지난 시간으로는 등록할 수 없습니다.")

    raw = payload.get("members")
    members = raw if isinstance(raw, list) else _split_names(str(raw or ""))
    members = [unicodedata.normalize("NFC", str(n)).strip() for n in members]
    seen: list[str] = []
    for n in members:
        if n and n not in seen:
            seen.append(n)
    if not seen:
        raise HTTPException(status_code=400, detail="파티원을 1명 이상 입력해주세요.")
    if len(seen) > BOSS_PARTY_MAX_MEMBERS:
        raise HTTPException(status_code=400, detail=f"파티원은 최대 {BOSS_PARTY_MAX_MEMBERS}명입니다.")
    if any(len(n) > 20 for n in seen):
        raise HTTPException(status_code=400, detail="닉네임이 너무 깁니다.")

    note = unicodedata.normalize("NFC", str(payload.get("note") or "")).strip()
    if len(note) > BOSS_NOTE_MAX:
        raise HTTPException(status_code=400, detail=f"메모는 {BOSS_NOTE_MAX}자 이내로 입력해주세요.")

    return {"boss": boss, "difficulty": diff, "date": date, "time": tm, "members": seen, "note": note}


def _boss_public(item: dict, now: str) -> dict:
    """비밀번호 해시/솔트는 절대 내보내지 않는다."""
    boss = item.get("boss", "")
    return {
        "id": int(item["created_at"]),
        "boss": boss,
        "boss_name": BOSSES.get(boss, (boss, []))[0],
        "difficulty": item.get("difficulty", ""),
        "date": item.get("date", ""),
        "time": item.get("time", ""),
        "members": list(item.get("members") or []),
        "note": item.get("note", ""),
        # 시작 시각이 지나면 비활성
        "active": f"{item.get('date', '')} {item.get('time', '')}" > now,
        "updated_at": int(item["updated_at"]) if item.get("updated_at") else None,
    }


def _boss_rows() -> list[dict]:
    from boto3.dynamodb.conditions import Key
    resp = memo_table.query(KeyConditionExpression=Key("pk").eq(BOSS_PK), Limit=BOSS_PARTY_MAX)
    return resp.get("Items", [])


def _boss_get(party_id: int) -> dict:
    item = memo_table.get_item(Key={"pk": BOSS_PK, "created_at": party_id}).get("Item")
    if not item:
        raise HTTPException(status_code=404, detail="파티를 찾을 수 없습니다.")
    return item


def _boss_check_pw(item: dict, pw: str, naby_admin: str | None) -> None:
    """파티 비밀번호 확인. 편집 권한 있는 관리자 세션은 통과(비밀번호 분실 대비)."""
    username = _verify_session(naby_admin)
    if username and username not in VIEWER_NAMES:
        return
    pid = int(item["created_at"])
    now = time.time()
    fails = [t for t in _BOSS_PW_FAILS[pid] if now - t < _BOSS_PW_FAIL_WINDOW]
    _BOSS_PW_FAILS[pid] = fails
    if len(fails) >= _BOSS_PW_FAIL_LIMIT:
        raise HTTPException(status_code=429, detail="비밀번호를 너무 많이 틀렸습니다. 10분 뒤 다시 시도해주세요.")
    expected = item.get("pw_hash", "")
    if not pw or not expected or not hmac.compare_digest(_boss_hash_pw(str(pw), item.get("pw_salt", "")), expected):
        fails.append(now)
        raise HTTPException(status_code=403, detail="비밀번호가 일치하지 않습니다.")
    _BOSS_PW_FAILS.pop(pid, None)


@app.get("/api/boss-parties")
def list_boss_parties():
    now = _boss_now()
    rows = [_boss_public(i, now) for i in _boss_rows()]
    active = sorted((r for r in rows if r["active"]), key=lambda r: (r["date"], r["time"]))
    inactive = sorted((r for r in rows if not r["active"]), key=lambda r: (r["date"], r["time"]), reverse=True)
    bosses = [{"key": k, "name": v[0], "difficulties": v[1]} for k, v in BOSSES.items()]
    return {"today": now[:10], "now": now, "parties": active + inactive, "bosses": bosses}


@app.post("/api/boss-parties")
def create_boss_party(payload: dict = Body(...)):
    fields = _boss_validate(payload)
    pw = str(payload.get("password") or "")
    if len(pw) < BOSS_PW_MIN:
        raise HTTPException(status_code=400, detail=f"비밀번호는 {BOSS_PW_MIN}자 이상이어야 합니다.")
    if len(_boss_rows()) >= BOSS_PARTY_MAX:
        raise HTTPException(status_code=400, detail="등록 가능한 파티 수를 초과했습니다. 지난 파티를 정리해주세요.")
    salt = os.urandom(16).hex()
    now = int(time.time() * 1000)
    item = {"pk": BOSS_PK, "created_at": now, **fields,
            "pw_salt": salt, "pw_hash": _boss_hash_pw(pw, salt)}
    memo_table.put_item(Item=item)
    return {"party": _boss_public(item, _boss_now())}


@app.post("/api/boss-parties/{party_id}/verify")
def verify_boss_party(party_id: int, payload: dict = Body(...), naby_admin: str = Cookie(None)):
    """수정 폼을 열기 전에 비밀번호만 먼저 확인한다."""
    _boss_check_pw(_boss_get(party_id), str(payload.get("password") or ""), naby_admin)
    return {"ok": True}


@app.put("/api/boss-parties/{party_id}")
def update_boss_party(party_id: int, payload: dict = Body(...), naby_admin: str = Cookie(None)):
    item = _boss_get(party_id)
    _boss_check_pw(item, str(payload.get("password") or ""), naby_admin)
    fields = _boss_validate(payload)
    item.update(fields)
    item["updated_at"] = int(time.time() * 1000)
    memo_table.put_item(Item=item)
    return {"party": _boss_public(item, _boss_now())}


BOSS_ICS_DURATION_MIN = 60     # 캘린더 일정 길이
BOSS_ICS_ALARM_MIN = 30        # 시작 N분 전 휴대폰 알림


def _ics_escape(s: str) -> str:
    return (str(s).replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,")
            .replace("\r\n", "\\n").replace("\n", "\\n"))


def _ics_fold(line: str) -> str:
    """RFC 5545: 한 줄 75바이트 초과 시 접는다 (UTF-8 글자 중간에서 자르지 않음)."""
    out, cur = [], ""
    for ch in line:
        limit = 75 if not out else 74          # 이어지는 줄은 앞 공백 1바이트
        if len((cur + ch).encode("utf-8")) > limit:
            out.append(cur)
            cur = ch
        else:
            cur += ch
    out.append(cur)
    return "\r\n ".join(out)


@app.get("/api/boss-parties/{party_id}/ics")
def boss_party_ics(party_id: int):
    """휴대폰 캘린더에 추가할 .ics — 시작 30분 전 알림 포함. 공개 정보만 담는다."""
    from urllib.parse import quote
    item = _boss_get(party_id)
    p = _boss_public(item, _boss_now())
    start_kst = datetime.strptime(f"{p['date']} {p['time']}", "%Y-%m-%d %H:%M").replace(tzinfo=KST)
    start = start_kst.astimezone(timezone.utc)
    end = start + timedelta(minutes=BOSS_ICS_DURATION_MIN)
    fmt = "%Y%m%dT%H%M%SZ"
    title = f"[보스] {p['boss_name']} {p['difficulty']}"
    desc = "파티원: " + ", ".join(p["members"])
    if p["note"]:
        desc += "\n메모: " + p["note"]
    seq = int((p["updated_at"] or 0) // 1000)   # 수정할 때마다 증가 → 다시 추가 시 갱신
    lines = [
        "BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//NabySuro//Boss Party//KO", "CALSCALE:GREGORIAN", "METHOD:PUBLISH",
        "BEGIN:VEVENT",
        f"UID:boss-party-{party_id}@nabysuro",
        f"SEQUENCE:{seq}",
        f"DTSTAMP:{datetime.now(timezone.utc).strftime(fmt)}",
        f"DTSTART:{start.strftime(fmt)}",
        f"DTEND:{end.strftime(fmt)}",
        f"SUMMARY:{_ics_escape(title)}",
        f"DESCRIPTION:{_ics_escape(desc)}",
        "BEGIN:VALARM", "ACTION:DISPLAY", f"DESCRIPTION:{_ics_escape(title)}",
        f"TRIGGER:-PT{BOSS_ICS_ALARM_MIN}M", "END:VALARM",
        "END:VEVENT", "END:VCALENDAR",
    ]
    body = "\r\n".join(_ics_fold(l) for l in lines) + "\r\n"
    fname = f"boss-{p['date']}.ics"
    return Response(
        content=body.encode("utf-8"),
        media_type="text/calendar; charset=utf-8",
        headers={"Content-Disposition": f"inline; filename=\"{fname}\"; filename*=UTF-8''{quote(fname)}"},
    )


@app.delete("/api/boss-parties/{party_id}")
def delete_boss_party(party_id: int, payload: dict = Body(default={}), naby_admin: str = Cookie(None)):
    item = _boss_get(party_id)
    _boss_check_pw(item, str((payload or {}).get("password") or ""), naby_admin)
    memo_table.delete_item(Key={"pk": BOSS_PK, "created_at": party_id})
    return {"ok": True}


@app.get("/")
def root():
    return FileResponse("static/index.html")          # 공개 페이지

@app.get("/login")
def login_page():
    return FileResponse("static/login.html")          # 관리자 로그인

@app.get("/admin")
def admin_page():
    # 개요 페이지는 제거됨(공개 메인의 축소판이라 중복). 관리 페이지로 이동.
    return RedirectResponse("/manage")

@app.get("/manage")
def manage_page():
    return FileResponse("static/management.html")     # 관리자 관리

@app.get("/detection")
def detection_page():
    return FileResponse("static/detection.html")      # 불성실 참여 탐지 (베타)

@app.get("/member")
def member_page():
    return FileResponse("static/member.html")         # 회원 히스토리 (공개)

@app.get("/memo")
def memo_page():
    return FileResponse("static/memo.html")           # 간부 메모 (관리자)

@app.get("/aurora")
def aurora_page():
    return FileResponse("static/aurora.html")         # 오로라 서버 길드 수로 Top10 랭킹/타임라인

@app.get("/boss")
def boss_page():
    return FileResponse("static/boss.html")           # 보스 파티 스케줄러 (공개)


app.mount("/static", StaticFiles(directory="static"), name="static")
