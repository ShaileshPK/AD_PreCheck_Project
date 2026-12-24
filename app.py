"""
===============================================================================
Ad Order Analytics Pipeline & Dashboard
===============================================================================
This program is a robust, end-to-end data ingestion pipeline and web dashboard 
for tracking and analyzing Ad Orders. 

How it Works (Architecture):
-------------------------------------------------------------------------------
1. Background Data Pipeline (Polling):
   - A background thread wakes up every 2 minutes (POLL_INTERVAL).
   - [data_check]: Scans the 'TXT IN' directory for new `.txt` log files that 
     haven't been processed yet (tracked in the `processed_files` DB table).
   - [data_fetcher]: Reads and parses the raw tab-separated data from the new 
     text files into Python dictionaries.
   - [data_updater]: Inserts the parsed records into the local SQLite database 
     (`ads.db` -> `ad_orders` table). It uses a UNIQUE constraint on 
     (source_file, sapsub_id) to automatically prevent duplicate entries.

2. SQLite3 Database (`ads.db`):
   - Requires no external server setup. Automatically initializes on deployment.
   - Stores all ad records permanently so the frontend loads instantly.
   - Stores user credentials in the `users` table.

3. Flask Web Server & Authentication:
   - Serves the frontend UI and JSON API endpoints (`/api/data`, `/api/status`).
   - Uses Flask Sessions to secure the dashboard. Users must log in via 
     `/login` to access the main dashboard (`/`) or the APIs.
   - Default Credentials: admin / password123

4. Frontend Dashboard (`order_dashboard.html`):
   - A modern, responsive "glassmorphism" UI with Day/Night mode.
   - Fetches all data asynchronously from the `/api/data` endpoint.
   - Filters, Pivot Tables, and Charts are rendered dynamically on the client 
     side based on user interaction.

How to Run:
-------------------------------------------------------------------------------
Simply execute this file:
    python app.py

Then open your browser and navigate to:
    http://localhost:8080/
===============================================================================
"""

import os
import json
import sqlite3
import threading
import time
import logging
from flask import Flask, jsonify, send_file, request, session, redirect, url_for
from functools import wraps
from flask_cors import CORS
from datetime import datetime, timedelta # <-- Added timedelta here
from ldap3 import Server, Connection, ALL, SUBTREE

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
log = logging.getLogger(__name__)

app = Flask(__name__)
app.secret_key = 'super_secret_dashboard_key_123'
CORS(app)

# ── Paths (Dynamically adapted for zero-dependency portability) ─────────────────
# Uses the directory of this script as the root anchor point
#BASE_DIR       = os.path.dirname(os.path.abspath(__file__))
BASE_DIR     = r"D:\Responce"
#TXT_IN_FOLDER  = os.path.join(BASE_DIR, "TXT IN")
TXT_IN_FOLDER  = r"D:\Responce\TXT IN"
DB_PATH        = os.path.join(BASE_DIR, "ads.db")
POLL_INTERVAL  = 15   # seconds (2 minutes)

# Ensure the required directories exist structural-wise right away
os.makedirs(TXT_IN_FOLDER, exist_ok=True)

# ── DB helpers ─────────────────────────────────────────────────────────────────
def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with get_db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS ad_orders (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                source_file     TEXT    NOT NULL,
                sap_id        TEXT,
                sapsub_id       TEXT,
                pub_date        TEXT,
                edition         TEXT,
                position        TEXT,
                ad_type         TEXT,
                rate1           REAL    DEFAULT 0,
                rate2           REAL    DEFAULT 0,
                cost1           REAL    DEFAULT 0,
                cost2           REAL    DEFAULT 0,
                description     TEXT,
                agency          TEXT,
                client          TEXT,
                created         TEXT,
                assign        TEXT,
                booking_center  TEXT,
                inserted_at     TEXT,
                UNIQUE(source_file, sapsub_id)
            );
            
            CREATE INDEX IF NOT EXISTS idx_ad_orders_processed ON ad_orders(pub_date);
            CREATE INDEX IF NOT EXISTS idx_ad_orders_sap_id ON ad_orders(sap_id);

            CREATE TABLE IF NOT EXISTS processed_files (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                filename        TEXT    UNIQUE NOT NULL,
                processed_at      TEXT    NOT NULL,
                row_count       INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS order_issues (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                sap_id        TEXT    NOT NULL,
                edition       TEXT    NOT NULL DEFAULT '',
                issue_type    TEXT    NOT NULL,
                issue_subtype TEXT    NOT NULL DEFAULT '',
                comment       TEXT,
                raised_by     TEXT    NOT NULL,
                raised_at     TEXT    NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_order_issues_sap_id ON order_issues(sap_id);

            CREATE TABLE IF NOT EXISTS users (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                username        TEXT    UNIQUE NOT NULL,
                password        TEXT    NOT NULL
            );
        """)
        # Migration: add edition column to order_issues if it doesn't exist (safe no-op if already present)
        try:
            conn.execute("ALTER TABLE order_issues ADD COLUMN edition TEXT NOT NULL DEFAULT ''")
            log.info("Migration: added 'edition' column to order_issues")
        except Exception:
            pass  # Column already exists
        # Migration: add issue_subtype column to order_issues if it doesn't exist
        try:
            conn.execute("ALTER TABLE order_issues ADD COLUMN issue_subtype TEXT NOT NULL DEFAULT ''")
            log.info("Migration: added 'issue_subtype' column to order_issues")
        except Exception:
            pass  # Column already exists
        # Create compound index AFTER migration so edition column is guaranteed to exist
        try:
            conn.execute("CREATE INDEX IF NOT EXISTS idx_order_issues_sap_ed ON order_issues(sap_id, edition)")
        except Exception:
            pass  # Index already exists
        conn.execute("INSERT OR IGNORE INTO users (username, password) VALUES (?, ?)", ('admin', 'password123'))
        conn.execute("INSERT OR IGNORE INTO users (username, password) VALUES (?, ?)", ('shailesh.pudke', 'Bccl@123'))
        conn.execute("INSERT OR IGNORE INTO users (username, password) VALUES (?, ?)", ('mahesh.mishra2', 'Bccl@123'))
    log.info("Database initialised at %s", DB_PATH)

def data_check():
    try:
        all_files = [f for f in os.listdir(TXT_IN_FOLDER) if f.lower().endswith('.txt')]
    except FileNotFoundError:
        log.warning("TXT IN folder not found: %s", TXT_IN_FOLDER)
        return []
    if not all_files:
        return []

    with get_db() as conn:
        done = {row[0] for row in conn.execute("SELECT filename FROM processed_files")}

    new_files = sorted(set(all_files) - done)
    if new_files:
        log.info("data_check: %d new file(s) found: %s", len(new_files), new_files)
    else:
        log.info("data_check: no new files.")
    return new_files

def data_fetcher(filename):
    filepath = os.path.join(TXT_IN_FOLDER, filename)
    records = []

    with open(filepath, 'r', encoding='utf-8', errors='replace') as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line:
                continue

            cols = [c.strip() for c in line.split('\t')]
            if len(cols) < 15:
                continue

            # ── Agency / Client ───────────────────────────────────────────
            agency_client = cols[11]
            parts = agency_client.split('/')

            agency = parts[0].replace(parts[0].split(' ')[0], '').strip() if ' ' in parts[0] else parts[0]

            client = parts[1].replace(parts[1].split(' ')[0], '').strip() if len(parts) > 1 and ' ' in parts[1] else (parts[1] if len(parts) > 1 else agency)

            agency = agency or "UNKNOWN"
            client = client or "UNKNOWN"

            # ── Pub date (col[17] preferred, fallback col[2]) ─────────────
            pub_raw = cols[17] if len(cols) > 17 else cols[2]
            if '-' in pub_raw:
                pub_date = pub_raw.split(' ')[0]
            elif len(pub_raw) == 8:
                pub_date = f"{pub_raw[:4]}-{pub_raw[4:6]}-{pub_raw[6:]}"
            else:
                pub_date = pub_raw

            created_raw   = cols[12] if len(cols) > 12 else ""
            processed_raw = cols[13] if len(cols) > 13 else ""
            created_date   = created_raw.split('.')[0] if '.' in created_raw else created_raw
            assign_date = processed_raw.split('.')[0] if '.' in processed_raw else processed_raw # chnage publish_date to assign_date

            def safe_float(val):
                try: return float(val)
                except (ValueError, TypeError): return 0.0

            records.append({
                "source_file":    filename,
                "sap_id":       cols[0],
                "sapsub_id":       cols[1],
                "pub_date":       pub_date,
                "edition":        cols[3],
                "position":       cols[4],
                "ad_type":        cols[5],
                "rate1":          safe_float(cols[6]),
                "rate2":          safe_float(cols[7]),
                "cost1":          safe_float(cols[8]),
                "cost2":          safe_float(cols[9]),
                "description":    cols[10],
                "agency":         agency,
                "client":         client,
                "created":        created_date,
                "assign":         assign_date,
                "booking_center": cols[14],
                "inserted_at":    datetime.now().isoformat(timespec='seconds'),
            }) # Change code publish to assign

    log.info("data_fetcher: parsed %d rows from '%s'", len(records), filename)
    
    return records

def data_updater(filename, records):
    inserted = 0
    skipped  = 0
    
    with get_db() as conn:
        for rec in records:
            try:
                conn.execute("""
                    INSERT OR IGNORE INTO ad_orders
                    (source_file, sap_id, sapsub_id, pub_date, edition, position,
                     ad_type, rate1, rate2, cost1, cost2, description, agency,
                     client, created, assign, booking_center, inserted_at)
                    VALUES
                    (:source_file, :sap_id, :sapsub_id, :pub_date, :edition, :position,
                     :ad_type, :rate1, :rate2, :cost1, :cost2, :description, :agency,
                     :client, :created, :assign, :booking_center, :inserted_at)
                """, rec) # Change code publish to assign
                if conn.execute("SELECT changes()").fetchone()[0]:
                    inserted += 1
                else:
                    skipped += 1
            except Exception as e:
                log.error("Row insert error: %s | row=%s", e, rec)

        conn.execute("""
            INSERT OR REPLACE INTO processed_files (filename, processed_at, row_count)
            VALUES (?, ?, ?)
        """, (filename, datetime.now().isoformat(timespec='seconds'), inserted))
        
    log.info(
        "data_updater: '%s' → inserted=%d, skipped(dup)=%d",
        filename, inserted, skipped
    )

# ── NEW: 20-Day Cleanup Function ───────────────────────────────────────────────
def cleanup_old_data(): # Change code publish to pub_date
    """Delete records from ad_orders where pub_date date is older than 30 days."""
    try:
        # Calculate the date strictly 30 days ago in YYYY-MM-DD format
        cutoff_date = (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d')
        
        with get_db() as conn:
            cursor = conn.execute("DELETE FROM ad_orders WHERE pub_date < ?", (cutoff_date,))
            deleted_count = cursor.rowcount
            
            if deleted_count > 0:
                log.info("cleanup_old_data: Automatically removed %d records older than %s", deleted_count, cutoff_date)
    except Exception as e:
        log.error("Error cleaning up old data: %s", e)

# ── UPDATED: Added cleanup to pipeline cycle ──────────────────────────────────
def run_pipeline():
    new_files = data_check()
    for filename in new_files:
        try:
            records = data_fetcher(filename)
            data_updater(filename, records)
        except Exception as e:
            log.error("Pipeline error for '%s': %s", filename, e)
            
    # Trigger cleanup dynamically every time the pipeline checks for files
    cleanup_old_data()

def start_background_poller():
    def poller():
        run_pipeline()
        while True:
            time.sleep(POLL_INTERVAL)
            run_pipeline()
    t = threading.Thread(target=poller, daemon=True, name="DataPoller")
    t.start()

# ── Authentication ─────────────────────────────────────────────────────────────
def login_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if not session.get('logged_in'):
            return redirect(url_for('login_page'))
        return f(*args, **kwargs)
    return decorated_function
# LAPD Authentication -----------------------------------------
def authenticate_ad(user_input, password):
    #ad_server = "10.200.96.51"
    ad_server = "10.200.105.41"
    port = 389
    
    parts = user_input.split("@")
    if len(parts) > 1:
        username = parts[0].lower()
        domain_parts = parts[1].split(".")
        domains = [domain_parts[0], "TIMESOFINDIA", "TIMESGROUP"]
    else:
        username = user_input.lower()
        domains = ["TIMESOFINDIA", "TIMESGROUP"]
        
    bind_success = False
    active_rdn = ""
    active_search_base = "dc=TIMESOFINDIA,dc=COM"
    
    try:
        server = Server(ad_server, port=port, get_info=ALL)
        for domain in domains:
            if '.' in domain:
                upn_domain = domain
                netbios_domain = domain.split('.')[0]
            else:
                netbios_domain = domain
                upn_domain = f"{domain}.COM"

            bind_users = [
                f"{netbios_domain}\\{username}",
                f"{username}@{upn_domain}"
            ]
            
            for ldap_rdn in bind_users:
                conn = Connection(server, user=ldap_rdn, password=password, auto_bind=False)
                try:
                    if conn.bind():
                        bind_success = True
                        active_rdn = ldap_rdn
                        if netbios_domain.upper() == "TIMESOFINDIA":
                            active_search_base = "dc=TIMESOFINDIA,dc=COM"
                        else:
                            active_search_base = "dc=TIMESGROUP,dc=COM"
                        break
                    else:
                        log.warning("Bind rejected for %s: %s", ldap_rdn, conn.result)
                except Exception as bind_err:
                    log.warning("Bind attempt failed for %s: %s", ldap_rdn, bind_err)
                    continue
            if bind_success:
                break
                
        if bind_success:
            search_filter = f"(sAMAccountName={username})"
            conn.search(
                search_base=active_search_base,
                search_filter=search_filter,
                search_scope=SUBTREE,
                attributes=['l', 'cn']
            )
            
            location = "N/A"
            display_name = username
            
            if conn.entries:
                entry = conn.entries[0]
                if 'l' in entry and entry.l.value:
                    location = entry.l.value
                if 'cn' in entry and entry.cn.value:
                    display_name = entry.cn.value
                    
            conn.unbind()
            log.info("AD authentication successful for user RDN: %s", active_rdn)
            return True, username, location, display_name
        else:
            log.warning("AD authentication failed for username: %s after trying domains: %s", username, domains)
            return False, username, None, None
            
    except Exception as e:
        log.error("LDAP/AD general authentication error: %s", e)
        return False, username, None, None

@app.route('/login', methods=['GET', 'POST'])
def login_page():
    if request.method == 'POST':
        username_input = request.form.get('username')
        password = request.form.get('password')


         # 1. Try Active Directory authentication
        ad_success, username, location, display_name = authenticate_ad(username_input, password)
        
        if ad_success:
            # Dynamically auto-register successfully authenticated AD users locally
            with get_db() as conn:
                conn.execute("INSERT OR IGNORE INTO users (username, password) VALUES (?, ?)", (username, 'AD_AUTHENTICATED'))
                conn.commit()

            session['logged_in'] = True
            session['username'] = username
            session['loc'] = location
            session['displayName'] = display_name
            log.info("AD Login successful: %s (%s, %s)", username, display_name, location)
            return redirect(url_for('index'))
                    
        # 2. Fallback to local database authentication
        with get_db() as conn:
            user = conn.execute("SELECT * FROM users WHERE username = ? AND password = ?", (username_input, password)).fetchone()
            if user:
                session['logged_in'] = True
                session['username'] = user['username']
                session['loc'] = "Local"
                session['displayName'] = user['username']
                log.info("Local Fallback Login successful: %s", user['username'])
                return redirect(url_for('index'))
            else:
                return redirect(url_for('login_page', error='1'))
                
    return send_file(os.path.join(BASE_DIR, 'login.html'))


@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('login_page'))

@app.route('/')
@login_required
def index():
    return send_file(os.path.join(BASE_DIR, 'order_dashboard.html'))

@app.route('/api/config')
@login_required     
def get_config():
    try:
        with open(os.path.join(BASE_DIR, 'config.json'), 'r', encoding='utf-8') as f:
            return jsonify(json.load(f))
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/publication-config')
@login_required     
def get_publication_config():
    try:
        with open(os.path.join(BASE_DIR, 'Publication_Config.json'), 'r', encoding='utf-8') as f:
            return jsonify(json.load(f))
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/data')
@login_required
def get_data():
    try:
        date_param = request.args.get('date') # new line
        with get_db() as conn:
            if date_param:
                rows = conn.execute("""
                    SELECT sap_id, sapsub_id, pub_date, edition, position, ad_type,
                           rate1, rate2, cost1, cost2, description, agency, client,
                           created, assign, booking_center, source_file
                    FROM   ad_orders
                    WHERE  pub_date LIKE ?
                    ORDER  BY rowid
                """, (f"{date_param}%",)).fetchall()
            else:
                rows = conn.execute("""
                    SELECT sap_id, sapsub_id, pub_date, edition, position, ad_type,
                       	   rate1, rate2, cost1, cost2, description, agency, client,
                           created, assign, booking_center, source_file
                    FROM   ad_orders
                    ORDER  BY rowid
                """).fetchall() # change code publish to assign
        data = [dict(r) for r in rows]

        with get_db() as conn:
            latest = conn.execute("SELECT filename FROM processed_files ORDER BY processed_at DESC LIMIT 1").fetchone()
        latest_name = latest[0] if latest else "N/A"

        return jsonify({"filename": latest_name, "data": data})
    except Exception as e:
        return jsonify({"error": str(e)}), 500
# ── Real-time Active Locks for Multi-user view synchronization ──────────────────
active_locks = {}
locks_lock = threading.Lock()

@app.route('/api/locks', methods=['GET'])
@login_required
def get_locks():
    current_time = time.time()
    current_username = session.get('username', '')
    
    with locks_lock:
        # Auto-release locks older than 12 seconds
        expired = [k for k, v in active_locks.items() if current_time - v['last_seen'] > 12]
        for k in expired:
            del active_locks[k]
            
        return jsonify({
            "locks": {k: {"username": v['username'], "client_id": v['client_id']} for k, v in active_locks.items()},
            "current_user": current_username
        })

@app.route('/api/locks/lock', methods=['POST'])
@login_required
def acquire_lock():
    data = request.get_json() or {}
    sap_id = (data.get('sap_id') or '').strip()
    client_id = (data.get('client_id') or '').strip()
    if not sap_id:
        return jsonify({"error": "sap_id is required"}), 400
        
    base_sap_id = sap_id.split('_')[0]
    username = session.get('username', '')
    current_time = time.time()
    
    with locks_lock:
        existing = active_locks.get(base_sap_id)
        if existing and existing['client_id'] != client_id and current_time - existing['last_seen'] <= 12:
            return jsonify({
                "success": False, 
                "message": f"This SAP ID is currently open by user '{existing['username']}'."
            }), 409
            
        active_locks[base_sap_id] = {
            "username": username,
            "client_id": client_id,
            "last_seen": current_time
        }
        return jsonify({"success": True})

@app.route('/api/locks/unlock', methods=['POST'])
@login_required
def release_lock():
    data = request.get_json() or {}
    sap_id = (data.get('sap_id') or '').strip()
    client_id = (data.get('client_id') or '').strip()
    if not sap_id:
        return jsonify({"error": "sap_id is required"}), 400
        
    base_sap_id = sap_id.split('_')[0]
    
    with locks_lock:
        existing = active_locks.get(base_sap_id)
        if existing and existing['client_id'] == client_id:
            del active_locks[base_sap_id]
        return jsonify({"success": True})


@app.route('/api/session-user')
@login_required
def get_session_user():
    """Return the currently logged-in user's info for the frontend."""
    return jsonify({
        "username":    session.get('username', ''),
        "displayName": session.get('displayName') or session.get('username', 'Unknown')
    })

@app.route('/api/issues', methods=['GET'])
@login_required
def get_issues():
    """Return all raised issues from the order_issues table."""
    try:
        with get_db() as conn:
            rows = conn.execute("""
                SELECT id, sap_id, edition, issue_type, issue_subtype, comment, raised_by, raised_at
                FROM order_issues
                ORDER BY raised_at DESC
            """).fetchall()
        return jsonify({"issues": [dict(r) for r in rows]})
    except Exception as e:
        log.error("get_issues error: %s", e)
        return jsonify({"error": str(e)}), 500

@app.route('/api/issues', methods=['POST'])
@login_required
def post_issue():
    """Save a new issue raised by the current user, scoped to sap_id + edition."""
    try:
        data = request.get_json()
        if not data:
            return jsonify({"error": "No data provided"}), 400
        sap_id        = (data.get('sap_id')        or '').strip()
        edition       = (data.get('edition')       or '').strip()
        issue_type    = (data.get('issue_type')    or '').strip()
        issue_subtype = (data.get('issue_subtype') or '').strip()
        comment       = (data.get('comment')       or '').strip()
        if not sap_id or not issue_type:
            return jsonify({"error": "sap_id and issue_type are required"}), 400
        raised_by = session.get('displayName') or session.get('username', 'Unknown')
        raised_at = datetime.now().isoformat(timespec='seconds')
        with get_db() as conn:
            conn.execute("""
                INSERT INTO order_issues (sap_id, edition, issue_type, issue_subtype, comment, raised_by, raised_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (sap_id, edition, issue_type, issue_subtype, comment, raised_by, raised_at))
        log.info("Issue raised by %s on SAP ID %s [%s]: [%s - %s] %s", raised_by, sap_id, edition, issue_type, issue_subtype, comment)
        return jsonify({"success": True})
    except Exception as e:
        log.error("post_issue error: %s", e)
        return jsonify({"error": str(e)}), 500

def map_product_from_edition(edition, pub_groups):
    if not edition:
        return "UNKNOWN"
    ed_upper = edition.upper().strip()
    
    # Try exact match first
    for prod, eds in pub_groups.items():
        eds_upper = [e.upper().strip() for e in eds]
        if ed_upper in eds_upper:
            return prod
            
    # Try stripping common prefixes VK, NG, MU, ST, STO, NB, HD
    for prefix in ['VK', 'NG', 'MU', 'ST', 'STO', 'NB', 'HD']:
        if ed_upper.startswith(prefix) and len(ed_upper) > len(prefix):
            stripped = ed_upper[len(prefix):]
            for prod, eds in pub_groups.items():
                eds_upper = [e.upper().strip() for e in eds]
                if stripped in eds_upper:
                    return prod
                    
    # Substring check fallback
    for prod, eds in pub_groups.items():
        for e in eds:
            e_upper = e.upper().strip()
            if e_upper in ed_upper or ed_upper in e_upper:
                return prod
                
    return "UNKNOWN"

@app.route('/api/export-marked-issues', methods=['POST'])
@login_required
def export_marked_issues():
    try:
        req_data = request.get_json() or {}
        date_type = req_data.get('date_type', 'pub_date')
        start_date = req_data.get('start_date')
        end_date = req_data.get('end_date')
        
        if not start_date or not end_date:
            return jsonify({"error": "Start date and End date are required"}), 400
            
        # Determine filtering field: pub_date, raised_at, assign
        if date_type not in ['pub_date', 'raised_at', 'assign']:
            date_type = 'pub_date'
            
        # Build SQL query joining order_issues with deduplicated ad_orders details
        query = """
            WITH ranked_orders AS (
                SELECT 
                    ao.*,
                    ROW_NUMBER() OVER (PARTITION BY ao.sap_id, COALESCE(ao.edition, '') ORDER BY ao.rowid DESC) as rn
                FROM ad_orders ao
                WHERE ao.sap_id IN (SELECT sap_id FROM order_issues)
            )
            SELECT 
                oi.id AS unique_id,
                oi.sap_id AS sap_id,
                COALESCE(oi.edition, '') AS edition,
                oi.issue_type AS issue_type,
                oi.issue_subtype AS issue_subtype,
                oi.comment AS comment,
                oi.raised_by AS raised_by,
                oi.raised_at AS raised_at,
                ao.sapsub_id AS sapsub_id,
                ao.pub_date AS pub_date,
                ao.position AS position,
                ao.ad_type AS ad_type,
                ao.rate1 AS rate1,
                ao.rate2 AS rate2,
                ao.cost1 AS cost1,
                ao.cost2 AS cost2,
                ao.description AS description,
                ao.agency AS agency,
                ao.client AS client,
                ao.created AS created,
                ao.assign AS assign,
                ao.booking_center AS booking_center,
                ao.source_file AS source_file
            FROM order_issues oi
            LEFT JOIN ranked_orders ao ON oi.sap_id = ao.sap_id AND COALESCE(oi.edition, '') = COALESCE(ao.edition, '') AND ao.rn = 1
        """
        
        # Apply date range filter on the chosen field
        if date_type == 'raised_at':
            query += " WHERE SUBSTR(oi.raised_at, 1, 10) BETWEEN ? AND ?"
        elif date_type == 'assign':
            query += " WHERE SUBSTR(ao.assign, 1, 10) BETWEEN ? AND ?"
        else:
            query += " WHERE ao.pub_date BETWEEN ? AND ?"
            
        query += " ORDER BY oi.raised_at DESC"
        
        with get_db() as conn:
            rows = conn.execute(query, (start_date, end_date)).fetchall()
            
        data = [dict(r) for r in rows]
        
        # Load publication config to map product dynamically
        pub_config_path = os.path.join(BASE_DIR, 'Publication_Config.json')
        pub_groups = {}
        try:
            with open(pub_config_path, 'r', encoding='utf-8') as f:
                pub_groups = json.load(f).get("PUBLICATION_GROUPS", {})
        except Exception as e:
            log.warning("Could not load Publication_Config.json: %s", e)

        for row_dict in data:
            edition_val = row_dict.get('edition', '')
            row_dict['product'] = map_product_from_edition(edition_val, pub_groups)

        import pandas as pd
        import io
        
        df = pd.DataFrame(data)
        if not df.empty:
            # Map fields to match user friendly column names
            column_mapping = {
                'unique_id': 'Unique ID',
                'sap_id': 'SAP ID',
                'sapsub_id': 'SAP Sub ID',
                'pub_date': 'Pub Date',
                'edition': 'Edition',
                'product': 'Product',
                'position': 'Position',
                'ad_type': 'Ad Type',
                'rate2': 'Size-Width (mm)',
                'cost2': 'Size-Height (mm)',
                'agency': 'Agency Name',
                'client': 'Client Name',
                'created': 'Created Date & Time',
                'assign': 'Assign Date & Time',
                'booking_center': 'Booking Center',
                'raised_by': 'Checked by',
                'raised_at': 'Ad Check Date/Time',
                'issue_type': 'Rating',
                'issue_subtype': 'Predifined comment',
                'comment': 'Comment details'
            }

            # Select and rename columns in exact order
            existing_cols = [c for c in column_mapping.keys() if c in df.columns]
            df = df[existing_cols].rename(columns=column_mapping)
        else:
            # Empty DataFrame with expected columns
            df = pd.DataFrame(columns=[
                'Unique ID', 'SAP ID', 'SAP Sub ID', 'Pub Date', 'Edition', 'Product', 'Position', 'Ad Type',
                'Size-Width (mm)', 'Size-Height (mm)', 'Agency Name', 'Client Name',
                'Created Date & Time', 'Assign Date & Time', 'Booking Center',
                'Checked by', 'Ad Check Date/Time', 'Rating', 'Predifined comment', 'Comment details'
            ])
            
        # Write to Excel in memory using openpyxl
        output = io.BytesIO()
        with pd.ExcelWriter(output, engine='openpyxl') as writer:
            df.to_excel(writer, index=False, sheet_name='Marked Issues')
            
            # Auto-adjust column widths using openpyxl
            workbook = writer.book
            worksheet = writer.sheets['Marked Issues']
            for col in worksheet.columns:
                max_len = 0
                for cell in col:
                    val = str(cell.value or '')
                    if len(val) > max_len:
                        max_len = len(val)
                col_letter = col[0].column_letter
                worksheet.column_dimensions[col_letter].width = max(max_len + 3, 10)
                
        output.seek(0)
        
        filename = f"Marked_Issues_Export_{start_date}_to_{end_date}.xlsx"
        
        return send_file(
            output,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            as_attachment=True,
            download_name=filename
        )
    except Exception as e:
        log.error("Export marked issues error: %s", e)
        return jsonify({"error": str(e)}), 500


if __name__ == '__main__':
    init_db()
    start_background_poller()
    log.info("Starting Flask on port 8080 …")
    app.run(host='0.0.0.0', port=8080, debug=False, use_reloader=False)