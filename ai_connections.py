"""Provider settings for the standalone KLinePilot SQLite workspace."""
import json
import os
import re
import tempfile
import urllib.error
import urllib.request

PROVIDERS = {
    "deepseek": ("DeepSeek", "https://api.deepseek.com"),
    "qwen": ("阿里云百炼 · 通义千问", "https://dashscope.aliyuncs.com/compatible-mode/v1"),
    "glm": ("智谱 GLM", "https://open.bigmodel.cn/api/paas/v4"),
    "kimi": ("月之暗面 Kimi", "https://api.moonshot.cn/v1"),
    "doubao": ("火山方舟豆包", "https://ark.cn-beijing.volces.com/api/v3"),
    "openai": ("OpenAI", "https://api.openai.com/v1"),
    "claude": ("Anthropic Claude", "https://api.anthropic.com"),
    "gemini": ("Google Gemini", "https://generativelanguage.googleapis.com/v1beta/openai"),
}
QWEN_URL = re.compile(r"https://(?:dashscope(?:-intl|-us)?\.aliyuncs\.com|cn-hongkong\.dashscope\.aliyuncs\.com|[a-zA-Z0-9-]+\.(?:cn-beijing|us-east-1|ap-southeast-1|ap-northeast-1|cn-hongkong|eu-central-1)\.maas\.aliyuncs\.com)/compatible-mode/v1/?")


def initialize(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS ai_connections(provider TEXT PRIMARY KEY, model TEXT NOT NULL,
          encrypted_key BLOB, base_url TEXT NOT NULL, workspace_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS ai_model_profiles(
          id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, name TEXT NOT NULL,
          model TEXT NOT NULL, encrypted_key BLOB, base_url TEXT NOT NULL, workspace_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS ai_active_model(id INTEGER PRIMARY KEY CHECK(id=1), profile_id INTEGER);
        INSERT OR IGNORE INTO ai_active_model VALUES(1,NULL);
        CREATE TABLE IF NOT EXISTS ai_weekly_settings(id INTEGER PRIMARY KEY CHECK(id=1), provider TEXT, auto INTEGER);
        INSERT OR IGNORE INTO ai_weekly_settings VALUES(1,'deepseek',0);
        CREATE TABLE IF NOT EXISTS ai_trade_auto(id INTEGER PRIMARY KEY CHECK(id=1), since TEXT);
        INSERT OR IGNORE INTO ai_trade_auto VALUES(1,NULL);
        CREATE TABLE IF NOT EXISTS ai_candidate_auto(id INTEGER PRIMARY KEY CHECK(id=1), since TEXT);
        INSERT OR IGNORE INTO ai_candidate_auto VALUES(1,NULL);
        CREATE TABLE IF NOT EXISTS ai_candidate_completed(topic TEXT, subject TEXT, report_id INTEGER NOT NULL,
          PRIMARY KEY(topic,subject));
        CREATE TABLE IF NOT EXISTS ai_strategy_reports(id INTEGER PRIMARY KEY, topic TEXT NOT NULL, subject TEXT NOT NULL,
          fingerprint TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, created TEXT NOT NULL,
          report TEXT NOT NULL,evidence TEXT NOT NULL,UNIQUE(topic,subject,fingerprint,provider,model));
        CREATE TABLE IF NOT EXISTS ai_weekly_reports(cutoff TEXT PRIMARY KEY, provider TEXT NOT NULL,
          model TEXT NOT NULL, created TEXT NOT NULL, report TEXT NOT NULL, evidence TEXT NOT NULL);
    """)


def provider_id(value):
    if not isinstance(value, str) or value not in PROVIDERS:
        raise ValueError("请选择支持的供应商")
    return value


def _cipher(directory, create=False):
    from cryptography.fernet import Fernet
    path = directory / ".ai-settings.key"
    if create and not path.exists():
        with tempfile.NamedTemporaryFile(dir=directory, delete=False) as tmp:
            try:
                tmp.write(Fernet.generate_key())
                tmp.flush()
                os.fsync(tmp.fileno())
                try:
                    os.link(tmp.name, path)
                except FileExistsError:
                    pass
            finally:
                os.unlink(tmp.name)
    return Fernet(path.read_bytes())


def options(provider, base, workspace):
    if base and (provider != "qwen" or not QWEN_URL.fullmatch(base)):
        raise ValueError("请填写百炼官方 compatible-mode/v1 端点")
    if workspace and (provider != "claude" or not re.fullmatch(r"[\w.-]{1,180}", workspace, re.ASCII)):
        raise ValueError("请核对 Claude 工作区 ID")


def field(payload, key, limit):
    value = payload.get(key) or ""
    if not isinstance(value, str) or len(value) > limit:
        raise ValueError("连接参数无效")
    return value.strip()


def model_id(provider, model):
    if provider == "deepseek" and model.lower() in ("deepseek-v4-flash", "deepseek-flash", "deepseep-flash"):
        return "deepseek-flash"
    return model


def connection_fields(payload):
    provider = provider_id(payload.get("provider"))
    model, key = field(payload, "model", 160), field(payload, "api_key", 4096)
    base, workspace = field(payload, "base_url", 300), field(payload, "workspace_id", 180)
    options(provider, base, workspace)
    if not model or (key and not re.fullmatch(r"[!-~]+", key)):
        raise ValueError("请核对模型 ID 和 API Key")
    return provider, model_id(provider, model), key, base, workspace


def profile_id(payload):
    value = payload.get("profile_id")
    if value is not None and (type(value) is not int or not 0 < value < 2**63):
        raise ValueError("连接编号无效")
    return value


def profile_row(conn, identifier):
    row = conn.execute("SELECT * FROM ai_model_profiles WHERE id=?", (identifier,)).fetchone()
    if row is None:
        raise ValueError("模型连接已删除或不存在")
    return row


def active_id(conn):
    return conn.execute("SELECT profile_id FROM ai_active_model WHERE id=1").fetchone()[0]


def selected_settings(conn, directory, provider):
    identifier = active_id(conn)
    return settings(conn, directory, provider, private=True, profile=identifier)


def delete(conn, payload):
    identifier = profile_id(payload)
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        if identifier is None:
            provider = provider_id(payload.get("provider"))
            deleted = conn.execute("DELETE FROM ai_connections WHERE provider=?", (provider,))
            active_provider = conn.execute("SELECT provider FROM ai_weekly_settings WHERE id=1").fetchone()[0]
            if deleted.rowcount and active_id(conn) is None and active_provider == provider:
                conn.execute("UPDATE ai_weekly_settings SET auto=0 WHERE id=1")
                conn.execute("UPDATE ai_trade_auto SET since=NULL WHERE id=1")
                conn.execute("UPDATE ai_candidate_auto SET since=NULL WHERE id=1")
        else:
            provider = profile_row(conn, identifier)["provider"]
            if active_id(conn) == identifier:
                conn.execute("UPDATE ai_active_model SET profile_id=NULL WHERE id=1")
                conn.execute("UPDATE ai_weekly_settings SET provider=?,auto=0 WHERE id=1", (provider,))
                conn.execute("UPDATE ai_trade_auto SET since=NULL WHERE id=1")
                conn.execute("UPDATE ai_candidate_auto SET since=NULL WHERE id=1")
            conn.execute("DELETE FROM ai_model_profiles WHERE id=?", (identifier,))


def test_settings(conn, directory, payload):
    provider = provider_id(payload.get("provider"))
    saved = settings(conn, directory, provider, private=True, profile=profile_id(payload))
    # Existing clients may still test by sending just the provider.
    if "model" not in payload:
        return saved
    _, model, key, base, workspace = connection_fields(payload)
    fallback = (os.getenv(f"ORBIT_AI_{provider.upper()}_API_KEY", "").strip()
                if payload.get("create_profile") is True else saved["api_key"])
    key = key or fallback
    return dict(provider=provider, model=model, api_key=key, base_url=base, workspace_id=workspace,
                configured=bool(key))


def save(conn, directory, payload):
    provider, model, key, base, workspace = connection_fields(payload)
    token = _cipher(directory, True).encrypt((provider+"\0"+key).encode()) if key else None
    identifier = profile_id(payload)
    if identifier is not None or payload.get("create_profile") is True:
        name = field(payload, "name", 80)
        if not name:
            name = model
        with conn:
            if identifier is None:
                cursor = conn.execute("""INSERT INTO ai_model_profiles
                    (provider,name,model,encrypted_key,base_url,workspace_id) VALUES(?,?,?,?,?,?)""",
                    (provider,name,model,token,base,workspace))
                return cursor.lastrowid
            cursor = conn.execute("""UPDATE ai_model_profiles SET name=?,model=?,
                encrypted_key=coalesce(?,encrypted_key),base_url=?,workspace_id=? WHERE id=? AND provider=?""",
                (name,model,token,base,workspace,identifier,provider))
            if not cursor.rowcount:
                raise ValueError("模型连接不存在或供应商不匹配")
            return identifier
    with conn:
        conn.execute("""INSERT INTO ai_connections VALUES(?,?,?,?,?) ON CONFLICT(provider) DO UPDATE SET
            model=excluded.model, encrypted_key=coalesce(excluded.encrypted_key,encrypted_key),
            base_url=excluded.base_url,workspace_id=excluded.workspace_id""", (provider, model, token, base, workspace))


def settings(conn, directory, provider, private=False, *, profile=None):
    row = (profile_row(conn, profile) if profile is not None else
           conn.execute("SELECT * FROM ai_connections WHERE provider=?", (provider,)).fetchone())
    if profile is not None and row["provider"] != provider:
        raise ValueError("模型连接的供应商不匹配")
    def value(name):
        return row[name] if row else os.getenv(f"ORBIT_AI_{provider.upper()}_{name.upper()}", "").strip()
    model = model_id(provider, value("model"))
    base, workspace = value("base_url"), value("workspace_id")
    key = os.getenv(f"ORBIT_AI_{provider.upper()}_API_KEY", "").strip()
    status = "环境变量" if key else "未配置"
    if row and row["encrypted_key"]:
        from cryptography.fernet import InvalidToken
        try:
            owner, key = _cipher(directory).decrypt(row["encrypted_key"]).decode().split("\0", 1)
            if owner != provider:
                raise ValueError()
            status = "已加密保存"
        except (OSError, InvalidToken, ValueError):
            key, status = "", "密钥需重新录入"
    try:
        options(provider, base, workspace)
        valid_options = True
    except ValueError:
        valid_options = False
        status = "端点或工作区需修正"
    result = dict(provider=provider, name=PROVIDERS[provider][0], model=model, key_status=status,
                  configured=bool(key and model and valid_options), base_url=base, workspace_id=workspace,
                  endpoint=base if base and valid_options else PROVIDERS[provider][1])
    result.update(profile_id=profile, label=row["name"] if profile is not None else None,
                  saved=row is not None)
    if private:
        result["api_key"] = key
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def http_diagnostic(error, provider):
    status = error.code
    if status in (400, 422):
        # Classify bounded vendor text without echoing it. It may contain keys or request data.
        try:
            payload = error.read(8192).decode("utf-8", errors="replace").lower()
        except OSError:
            payload = ""
        checks = (
            (("model_not_found", "model does not exist", "invalid model", "unsupported model", "model not found",
              "model_not_exist", "invalidmodel", "modelnotfound"), "模型 ID 无效或未开通，请从供应商控制台复制模型 ID"),
            (("context_length", "maximum context", "context window"), "输入超过模型上下文上限"),
            (("max_tokens", "max_completion_tokens"), "模型拒绝输出长度参数，请核对所选模型支持的范围"),
            (("enable_thinking", "reasoning_effort", "thinking"), "模型拒绝推理参数，请核对模型与端点是否匹配"),
            (("invalid_api_key", "invalidapikey", "invalid api key"), "API Key 无效，请核对密钥与供应商"),
            (("insufficient_quota", "insufficient balance", "quota"), "额度或余额不足，请检查供应商账户"),
        )
        detail = next((message for markers, message in checks if any(x in payload for x in markers)),
                      "请求参数被拒绝，请核对供应商控制台的模型或接入点 ID 与 API 地域")
        if provider == "deepseek" and "模型 ID" in detail:
            detail += "。Flash 请填写 deepseek-flash"
    else:
        detail = {401: "API Key 无效或已失效", 402: "余额不足", 403: "账号或密钥缺少访问权限",
                  404: "模型或端点不存在，请核对模型 ID 与 API 地域",
                  429: "调用限流或额度不足，请检查供应商账户"}.get(status, "供应商暂时不可用" if status >= 500 else "请求被拒绝")
    return f"供应商 HTTP {status} · {detail}"


def complete(config, prompt, *, probe=False):
    if not config["configured"]:
        raise ValueError("请填写模型 ID 和有效 API Key")
    provider = config["provider"]
    url = (config["base_url"] or PROVIDERS[provider][1]).rstrip("/")
    headers = {"Content-Type": "application/json"}
    model = model_id(provider, config["model"])
    body = dict(model=model, messages=[{"role": "user", "content": prompt}])
    tokens = 1024 if probe else 3072
    if provider == "claude":
        url += "/v1/messages"
        headers.update({"x-api-key": config["api_key"], "anthropic-version": "2023-06-01"})
        if config["workspace_id"]:
            headers["anthropic-workspace-id"] = config["workspace_id"]
        body["max_tokens"] = tokens
    else:
        url += "/chat/completions"
        headers["Authorization"] = "Bearer " + config["api_key"]
        body["max_completion_tokens" if provider == "openai" else "max_tokens"] = tokens
        if provider == "deepseek" and model in ("deepseek-flash", "deepseek-v4-pro"):
            body["thinking"] = {"type": "disabled"}
        if provider == "qwen":
            body["stream"] = True
    request = urllib.request.Request(url, json.dumps(body).encode(), headers)
    has_reasoning = False
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=65) as response:
            if provider == "qwen":
                parts, reason = [], None
                for line in response:
                    if not line.startswith(b"data:"):
                        continue
                    data = line[5:].strip()
                    if data == b"[DONE]":
                        break
                    for choice in json.loads(data)["choices"][:1]:
                        parts.append(choice["delta"].get("content") or "")
                        reason = choice.get("finish_reason") or reason
                text = "".join(parts)
            else:
                data = json.load(response)
                if provider == "claude":
                    text = "\n".join(b["text"] for b in data["content"] if b["type"] == "text")
                    reason = data["stop_reason"]
                else:
                    choice = data["choices"][0]
                    message = choice["message"]
                    text, reason = message.get("content"), choice.get("finish_reason")
                    has_reasoning = bool(message.get("reasoning_content"))
                    if message.get("refusal"):
                        reason = "refusal"
    except urllib.error.HTTPError as exc:
        try:
            message = http_diagnostic(exc, provider)
        finally:
            exc.close()
        raise ValueError(message) from None
    except (OSError, ValueError, KeyError, IndexError, TypeError):
        raise ValueError("无法连接供应商或读取响应，请检查网络与模型 ID") from None
    if reason in ("length", "max_tokens"):
        raise ValueError("模型输出达到长度上限，未收到完整正文")
    if reason in ("content_filter", "refusal", "safety", "sensitive"):
        raise ValueError("供应商的内容过滤终止了本次输出")
    if reason == "insufficient_system_resource":
        raise ValueError("供应商模型资源不足，请稍后复测")
    if reason not in ("stop", "end_turn", "stop_sequence"):
        raise ValueError("供应商未正常结束本次输出，请在 AI 连接页复测")
    if not isinstance(text, str) or not text.strip():
        if has_reasoning:
            raise ValueError("供应商只返回推理内容，正文为空，请在 AI 连接页复测")
        raise ValueError("供应商已结束响应，但正文为空，请在 AI 连接页复测")
    return text.strip()
