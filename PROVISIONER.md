# Provisioner — reverse proxy + user sync
powered by opus 4.6
Go-сервис (~1245 строк, `main.go`), который стоит между OpenWebUI и LiteLLM. Три задачи:

1. **Reverse proxy** (`/v1/`) — подменяет master key на per-user virtual key в каждом запросе
2. **User sync** (webhook + polling) — создаёт пользователей и ключи в LiteLLM
3. **Default group** — управляет группой по умолчанию в OpenWebUI и доступом к моделям

## Архитектура

```
OpenWebUI :8080 ─── /v1/* ──→ Provisioner :8000 ─── /v1/* ──→ LiteLLM :4000
                                    │
                         1. Читает X-OpenWebUI-User-Id
                         2. Ищет per-user key (memory → Postgres → create)
                         3. Подменяет Authorization header
                         4. Проксирует запрос + стримит ответ
```

**Зачем:** OpenWebUI шлёт все запросы с одним master key. LiteLLM не может отслеживать расход и обрезать бюджет без per-user ключа. Provisioner решает это прозрачной подменой.

## Конфигурация

### Env-переменные

| Переменная | Обязательная | Default | Описание |
|---|---|---|---|
| `LITELLM_MASTER_KEY` | да | — | Admin-ключ LiteLLM |
| `OPENWEBUI_DB_URL` | да | — | Postgres connection string (база openwebui) |
| `LITELLM_API_URL` | нет | `http://litellm:4000` | URL LiteLLM для API-вызовов provisioner'а |
| `LITELLM_INTERNAL_URL` | нет | `http://litellm:4000` | URL LiteLLM для проксируемых запросов |
| `LITELLM_DEFAULT_USER_BUDGET` | нет | `5` | Бюджет нового пользователя (USD) |
| `LITELLM_DEFAULT_BUDGET_DURATION` | нет | `30d` | Период сброса бюджета |
| `SYNC_INTERVAL_SECONDS` | нет | `30` | Интервал sync loop |
| `KEY_CACHE_TTL_SECONDS` | нет | `300` | TTL in-memory кеша ключей |
| `LISTEN_ADDR` | нет | `:8000` | Адрес HTTP-сервера |
| `DEFAULT_GROUP_NAME` | нет | `Default` | Имя группы по умолчанию в OpenWebUI |
| `DEFAULT_GROUP_MODELS` | нет | (пусто) | Список моделей через запятую для доступа группы |

### Таблицы в Postgres (auto-create при старте)

| Таблица | Назначение |
|---|---|
| `provisioner_keys` | `user_id → (api_key, token_id)` — per-user LiteLLM ключи |
| `provisioner_uid_map` | `owui_uid → litellm_uid` — маппинг когда ID в системах различаются |

Также при старте выполняется `ALTER TABLE provisioner_keys ADD COLUMN IF NOT EXISTS token_id TEXT` для миграции со старой схемы.

## Структура кода

### Типы

- **`Config`** (строка ~33) — все env-переменные, загружается в `loadConfig()`. Включает `DefaultGroupName` и `DefaultGroupModels`
- **`App`** (строка ~118) — главная структура: config, DB pool, два HTTP-клиента (`http` с timeout 15s для API, `streamHTTP` без timeout для стриминга), `keyCache` (sync.Map), `provisionLocks` (sync.Map), `uidMap` (sync.Map — кеш маппинга UID), `syncMu` (Mutex — предотвращает одновременные запуски syncOnce), `defaultGroupID` (кеш ID группы), `modelsReady` (atomic.Bool — флаг что доступ к моделям настроен)
- **`cachedKey`** (строка ~111) — ключ + время истечения кеша
- **`storedKey`** (строка ~116) — `apiKey` + `tokenID` — пара из Postgres

### main() — строка ~131

Запуск sync loop в горутине, HTTP-сервер с тремя эндпоинтами:
- `POST /webhook` → `handleWebhook`
- `/v1/` → `handleProxy`
- `GET /health` → `{"status":"ok"}`

Graceful shutdown по SIGINT/SIGTERM.

---

## Reverse Proxy

### handleProxy() — строка ~759

Основной hot path. Обрабатывает каждый запрос от OpenWebUI к LLM.

**Алгоритм:**
1. Читает `X-OpenWebUI-User-Id` и `X-OpenWebUI-User-Email` из заголовков
2. Резолвит OpenWebUI UID → LiteLLM UID через `resolveLiteLLMUID()`
3. Если путь "бюджетный" (`isBudgetedPath()`):
   - Без `user_id` → **403 Forbidden** (не fallback на master key)
   - Ищет per-user key через `getUserKey()`; при ошибке → **503 Service Unavailable**
4. Иначе — master key
5. Читает тело запроса, определяет streaming (`"stream": true` в JSON)
6. Проксирует запрос в LiteLLM с подменённым Authorization через `copyHeaders()`
7. **401 retry**: если LiteLLM вернул 401 — `invalidateAndDeleteKey()`, создаёт новый, повторяет запрос один раз
8. **Streaming error**: если `status >= 400` на streaming запросе — оборачивает ответ в SSE формат (`data: ...\ndata: [DONE]\n`) чтобы OpenWebUI корректно завершил запрос
9. **Streaming OK**: `proxyStream()` — построчно читает SSE и flush'ит через `http.Flusher`
10. **Non-streaming**: копирует status + headers + body как есть

### isBudgetedPath() — строка ~751

Возвращает `true` для путей, которые расходуют бюджет: `/v1/chat/`, `/v1/completions`, `/v1/embeddings`, `/v1/images/`. Остальные (например `/v1/models`) всегда используют master key — чтобы список моделей работал даже при исчерпанном бюджете.

### proxyStream() — строка ~905

Стриминг SSE ответа. `bufio.Scanner` с буфером 256KB, построчное чтение + flush.

---

## Key Management (per-user ключи)

### getUserKey() — строка ~488

Трёхуровневый поиск ключа:

1. **In-memory cache** (sync.Map, TTL 5 мин) — sub-ms
2. **Postgres** (`provisioner_keys`) — если кеш пуст или истёк
3. **Provision new key** через `provisionUserKey()` — если нет в Postgres

### provisionUserKey() — строка ~514

Создание нового ключа. Защищён per-user мьютексом (`provisionLocks`).

1. Double-check Postgres после захвата lock (другая горутина могла уже создать)
2. `ensureLiteLLMUser()` — убедиться что пользователь есть в LiteLLM (lazy-provision path)
3. `deleteOldUserKey()` — удаляет старый ключ из LiteLLM по `token_id` из Postgres
4. `POST /key/generate` — создаёт ключ с `key_alias = "proxy-{email}"`, без `max_budget` (бюджет на уровне user)
5. `saveUserKey()` — сохраняет `(api_key, token_id)` в Postgres + memory cache

### saveUserKey() — строка ~470

Upsert в `provisioner_keys` (user_id, api_key, token_id) + `cacheKey()`.

### cacheKey() — строка ~462

Записывает ключ в in-memory кеш с TTL из конфига.

### deleteLiteLLMKey() — строка ~571

Удаляет ключ из LiteLLM по `token_id` (hash). No-op если token_id пуст.

### getStoredTokenID() — строка ~582

Читает `token_id` для пользователя из `provisioner_keys`.

### deleteOldUserKey() — строка ~590

Удаляет существующий ключ пользователя из LiteLLM по token_id перед созданием нового. Использует `getStoredTokenID()` + `deleteLiteLLMKey()`.

### invalidateAndDeleteKey() — строка ~595

Удаляет ключ из всех слоёв: memory cache, Postgres, LiteLLM (по token_id). Используется при 401 retry и stale key в sync loop.

### validateKeyWithLiteLLM() — строка ~610

`GET /key/info?key={token_id}` — проверяет жив ли ключ по token_id. При сетевой ошибке возвращает `true` (fail-open). Если token_id пуст — тоже `true`.

### lookupTokenID() — строка ~360

`GET /key/info?key={apiKey}` — получает `token_id` (hash) для ключа. Используется после `POST /user/new`, который не возвращает token_id.

---

## User Management

### ensureLiteLLMUser() — строка ~284

Трёхуровневый поиск/создание пользователя в LiteLLM. Возвращает `(litellmUserID, autoKey, autoTokenID, error)`.

1. `GET /user/info?user_id={id}` — поиск по OpenWebUI UUID
2. Не найден → `findLiteLLMUserByEmail()` — поиск по email (для случая когда user создан в LiteLLM раньше provisioner'а)
3. Не найден → `POST /user/new` с бюджетом и ролью `internal_user`

`autoKey` и `autoTokenID` не пусты только при создании нового пользователя — LiteLLM автоматически генерирует ключ на `POST /user/new`. Token ID получается через дополнительный вызов `lookupTokenID()`.

При обнаружении существующего пользователя вызывает `reconcileLiteLLMUser()`. Обрабатывает 409 Conflict (race condition).

### reconcileLiteLLMUser() — строка ~375

Сравнивает текущее состояние пользователя в LiteLLM с желаемым:

| Поле | Проверка | Действие |
|---|---|---|
| `user_email` | != email из OpenWebUI | `POST /user/update` |
| `user_alias` | != name из OpenWebUI | `POST /user/update` |
| `max_budget` | `nil` (не задан) | Инициализирует значением из конфига |
| `budget_duration` | пусто | Инициализирует значением из конфига |

**Важно:** бюджет НЕ перезаписывается, если уже задан. Это позволяет менять бюджет вручную через LiteLLM UI.

### findLiteLLMUserByEmail() — строка ~261

`GET /user/list?user_email={email}` — поиск пользователя по email в LiteLLM.

---

## UID Mapping

### saveUIDMapping() — строка ~428

Сохраняет маппинг OpenWebUI UID → LiteLLM UID в `provisioner_uid_map`. Вызывается когда пользователь найден по email и его LiteLLM ID отличается от OpenWebUI ID. Пропускает если UIDs совпадают.

### resolveLiteLLMUID() — строка ~443

Транслирует OpenWebUI UID в LiteLLM UID. Трёхуровневый: sync.Map кеш → Postgres → identity (возвращает тот же ID). Identity-маппинги тоже кешируются чтобы избежать DB-запросов на каждый proxy request.

---

## Default Group Management

### ensureDefaultGroup() — строка ~645

Создаёт группу `DEFAULT_GROUP_NAME` в OpenWebUI если её нет. Кеширует ID группы в `App.defaultGroupID`. Owner — первый admin-пользователь.

### ensureUserInDefaultGroup() — строка ~687

Добавляет пользователя в группу по умолчанию (idempotent, `ON CONFLICT DO NOTHING`). Вызывается из webhook и sync loop для каждого пользователя.

### ensureDefaultGroupModelAccess() — строка ~705

Регистрирует модели из `DEFAULT_GROUP_MODELS` в таблице `model` и создаёт `access_grant` записи для группы по умолчанию. Выполняется в sync loop до полного успеха (`modelsReady` atomic flag). Если `DEFAULT_GROUP_MODELS` пуст — no-op.

### Вспомогательные

- **`newUUID()`** (строка ~624) — генерация UUID v4 через `crypto/rand`
- **`getAdminUserID()`** (строка ~637) — первый admin из OpenWebUI DB (owner для группы)

---

## Webhook

### handleWebhook() — строка ~928

`POST /webhook` — вызывается OpenWebUI при регистрации нового пользователя.

1. Парсит JSON payload (`action`, `event`, `user`)
2. Игнорирует всё кроме `action=signup` / `event=new_user`
3. Извлекает `email`, `name`, `id` из `user` (может быть объект или JSON-строка)
4. Если `id` отсутствует — ищет по email в OpenWebUI DB
5. **Step 1:** `ensureLiteLLMUser()` — создать/проверить пользователя
6. **Step 2:** Сохранить auto-generated key (с token_id) или `getUserKey()` для provisioning
7. **Step 3:** `ensureUserInDefaultGroup()` — добавить в группу по умолчанию

---

## Sync Loop

### syncLoop() — строка ~1006

Горутина. Ждёт 10 секунд (readiness сервисов), затем вызывает `syncOnce()` каждые N секунд. Использует `syncMu.TryLock()` чтобы пропустить цикл если предыдущий ещё выполняется.

### syncOnce() — строка ~1036

Полная синхронизация всех пользователей:

1. **Model access:** `ensureDefaultGroupModelAccess()` — при первом успешном запуске ставит `modelsReady = true`
2. Получает всех non-admin пользователей из OpenWebUI DB (собирает в slice, закрывает rows рано)
3. **Batch-load:** загружает все ключи из `provisioner_keys` в map (избегает N+1 запросов)
4. Для каждого пользователя:
   - `ensureLiteLLMUser()` — создать/reconcile пользователя в LiteLLM
   - `ensureUserInDefaultGroup()` — добавить в группу
   - Если новый (есть `autoKey`) → `saveUserKey()` с token_id
   - Если есть ключ в batch-map → `validateKeyWithLiteLLM()` по token_id
   - Если ключ мёртв → `invalidateAndDeleteKey()` + `getUserKey()` (re-provision)
   - Если ключа нет → `getUserKey()` (provision)
5. **Cache cleanup:** `cleanSyncMap()` для `keyCache`, `provisionLocks`, `uidMap` — удаляет записи для несуществующих пользователей
6. **Orphan cleanup:** `cleanOrphanKeys()` — удаляет из `provisioner_keys` и LiteLLM ключи пользователей, удалённых из OpenWebUI
7. Логирует статистику: users, keys_ok, keys_provisioned, keys_invalidated, errors, cache_cleaned, orphans_cleaned

### cleanOrphanKeys() — строка ~1153

Проходит по batch-loaded keyMap, находит user_id которых нет в activeIDs, удаляет ключ из LiteLLM (по token_id) и из `provisioner_keys`.

---

## Helpers

| Функция | Строка | Назначение |
|---|---|---|
| `loadDotenv()` | ~48 | Загрузка `.env` файла (для локальной разработки) |
| `envOr()` | ~95 | Env-переменная с default |
| `mustEnv()` | ~102 | Обязательная env-переменная (exit при отсутствии) |
| `liteLLMRequest()` | ~234 | HTTP-клиент для LiteLLM API (добавляет Authorization) |
| `findUserByEmail()` | ~221 | Поиск пользователя в OpenWebUI DB по email |
| `copyHeaders()` | ~1171 | Копирование HTTP-заголовков (для proxy) |
| `cleanSyncMap()` | ~1179 | Удаление из sync.Map записей не в keep-set |
| `strVal()` | ~1191 | Безопасное приведение `any` к `string` |
| `truncate()` | ~1205 | Обрезка строки для логов |
| `splitNonEmpty()` | ~1212 | Split строки с фильтрацией пустых элементов |
| `parseUserData()` | ~1227 | Парсинг `user` из webhook (может быть объект или JSON-строка) |

## Принципы

- **Strict на budgeted paths:** если user_id отсутствует на бюджетном пути → 403; если ключ не найден → 503 (не fallback на master key)
- **Graceful на non-budgeted paths:** `/v1/models` и т.д. всегда через master key
- **Idempotent:** повторный вызов webhook/sync для того же пользователя безопасен
- **Budget на уровне user, не key:** ключи создаются без `max_budget`, бюджет enforce'ится LiteLLM на уровне пользователя
- **Fail-open на validation:** при недоступности LiteLLM — ключ считается валидным (не инвалидируем при сетевых ошибках)
- **Token ID tracking:** все ключи хранятся с `token_id` (LiteLLM hash) для точного удаления без перечисления всех ключей пользователя
- **Orphan cleanup:** sync loop удаляет ключи пользователей, удалённых из OpenWebUI
- **Cache hygiene:** sync loop чистит sync.Map кеши от записей для несуществующих пользователей
