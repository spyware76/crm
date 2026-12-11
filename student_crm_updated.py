import os
import re
import secrets
import io
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import psycopg2
import psycopg2.errors
import psycopg2.pool
import streamlit as st

# =============================================================================
# CONFIGURATION & TIMEZONE (IST)
# =============================================================================
st.set_page_config(
    page_title="Student CRM",
    page_icon="🎓",
    layout="wide",
    initial_sidebar_state="collapsed",
)

IST = timezone(timedelta(hours=5, minutes=30))


def now_ist():
    return datetime.now(IST)


def today_ist_str():
    return now_ist().strftime("%Y-%m-%d")


def now_ist_str():
    return now_ist().strftime("%Y-%m-%d %H:%M:%S")


def get_database_url():
    try:
        if "DATABASE_URL" in st.secrets:
            return st.secrets["DATABASE_URL"]
    except Exception:
        pass
    return os.environ.get("DATABASE_URL")


DATABASE_URL = get_database_url()

STATUS_OPTIONS = ["Pending", "Interested", "Not Interested", "Confirm"]
COURSE_OPTIONS = ["BBA", "BCA", "BCOM", "Other"]

# =============================================================================
# STYLING
# =============================================================================
st.markdown(
    """
    <style>
      :root {
        --primary: #1e3a8a; --accent: #0f766e; --bg-soft: #f8fafc;
        --card-bg: #ffffff; --border: #e2e8f0; --text-main: #0f172a;
        --text-muted: #475569;
      }
      .stApp { background: var(--bg-soft); color: var(--text-main); }
      .app-header {
        background: linear-gradient(135deg,#1e3a8a 0%,#1d4ed8 60%,#0f766e 100%);
        color: white; padding: 1.15rem 1.4rem; border-radius: 14px;
        margin-bottom: 1rem; box-shadow: 0 4px 14px rgba(15,23,42,.08);
      }
      .app-header h1,.app-header h2,.app-header p {
        color: white !important; margin: 0;
      }
      .app-header p { opacity:.9; font-size:.92rem; margin-top:.25rem; }
      div[data-testid="stMetric"] {
        background:white; border:1px solid var(--border); border-radius:12px;
        padding:.8rem 1rem; box-shadow:0 1px 3px rgba(15,23,42,.04);
      }
      .student-card {
        background:white; border:1px solid var(--border);
        border-left:5px solid var(--primary); border-radius:12px;
        padding:.9rem 1rem; margin-bottom:.75rem;
        box-shadow:0 1px 4px rgba(15,23,42,.05);
      }
      .student-name { font-weight:700; font-size:1.05rem; color:#0f172a; }
      .student-meta { font-size:.88rem; color:#475569; margin-top:.35rem; }
      .call-link {
        display:inline-flex; align-items:center; gap:.35rem;
        background:#ecfdf5; color:#065f46 !important; border:1px solid #a7f3d0;
        padding:.32rem .7rem; border-radius:999px; text-decoration:none !important;
        font-weight:600; font-size:.92rem;
      }
      .stButton > button,.stFormSubmitButton > button,.stDownloadButton > button {
        min-height:2.65rem; border-radius:10px; font-weight:600;
      }
      @media(max-width:768px) {
        .block-container { padding:1rem .85rem 3rem !important; }
        .app-header { padding:.95rem 1rem; border-radius:12px; }
        .app-header h1 { font-size:1.35rem !important; }
      }
    </style>
    """,
    unsafe_allow_html=True,
)


def header(title, subtitle):
    st.markdown(
        f'<div class="app-header"><h2>{title}</h2><p>{subtitle}</p></div>',
        unsafe_allow_html=True,
    )


# =============================================================================
# THREAD-SAFE CONNECTION POOL & AUTO-RETRY FOR NEON
# =============================================================================
@st.cache_resource
def get_pool():
    if not DATABASE_URL:
        st.error("DATABASE_URL is not set. Add it to Streamlit Secrets or Environment Variables.")
        st.stop()
    return psycopg2.pool.ThreadedConnectionPool(
        minconn=1,
        maxconn=15,
        dsn=DATABASE_URL,
        connect_timeout=10,
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=5,
    )


@contextmanager
def db_session():
    """Checks out an isolated connection per user action and safely returns it."""
    pool = get_pool()
    raw_conn = None
    for attempt in range(3):
        try:
            raw_conn = pool.getconn()
            if raw_conn.closed != 0:
                pool.putconn(raw_conn, close=True)
                raw_conn = None
                continue
            if raw_conn.info.transaction_status == psycopg2.extensions.TRANSACTION_STATUS_INERROR:
                raw_conn.rollback()
            with raw_conn.cursor() as cur:
                cur.execute("SELECT 1")
            break
        except (psycopg2.OperationalError, psycopg2.InterfaceError, psycopg2.pool.PoolError):
            if raw_conn is not None:
                try:
                    pool.putconn(raw_conn, close=True)
                except Exception:
                    pass
                raw_conn = None
            if attempt == 2:
                get_pool.clear()
                pool = get_pool()
                raw_conn = pool.getconn()
            else:
                time.sleep(0.4 * (attempt + 1))

    try:
        yield raw_conn
        raw_conn.commit()
    except Exception:
        try:
            if raw_conn and raw_conn.closed == 0:
                raw_conn.rollback()
        except Exception:
            pass
        raise
    finally:
        if raw_conn is not None:
            try:
                pool.putconn(raw_conn, close=(raw_conn.closed != 0))
            except Exception:
                pass


def db_execute(sql, params=(), fetch=None):
    """Thread-safe query helper with automatic Neon cold-start retry."""
    pg_sql = sql.replace("?", "%s")
    for attempt in range(3):
        try:
            with db_session() as conn:
                with conn.cursor() as cur:
                    cur.execute(pg_sql, params)
                    if fetch == "one":
                        return cur.fetchone()
                    if fetch == "all":
                        return cur.fetchall()
                    return None
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if attempt == 2:
                raise
            time.sleep(0.5 * (attempt + 1))


def db_executemany(sql, seq_of_params):
    """Thread-safe batch write helper with automatic retry."""
    if not seq_of_params:
        return
    pg_sql = sql.replace("?", "%s")
    for attempt in range(3):
        try:
            with db_session() as conn:
                with conn.cursor() as cur:
                    cur.executemany(pg_sql, seq_of_params)
            return
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if attempt == 2:
                raise
            time.sleep(0.5 * (attempt + 1))


@st.cache_data(ttl=60, show_spinner=False)
def cached_query(sql, params=None):
    pg_sql = sql.replace("?", "%s")
    for attempt in range(3):
        try:
            with db_session() as conn:
                return pd.read_sql_query(pg_sql, conn, params=params)
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if attempt == 2:
                raise
            time.sleep(0.5 * (attempt + 1))


def clear_data_cache():
    cached_query.clear()


@st.cache_resource
def init_db():
    with db_session() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    username TEXT UNIQUE NOT NULL,
                    full_name TEXT NOT NULL,
                    department TEXT,
                    password TEXT NOT NULL,
                    role TEXT NOT NULL CHECK(role IN ('HOD','Faculty')),
                    is_active INTEGER DEFAULT 1,
                    created_at TEXT
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS sessions (
                    token TEXT PRIMARY KEY,
                    username TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
                    created_at TEXT
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS students (
                    id SERIAL PRIMARY KEY,
                    student_name TEXT NOT NULL,
                    phone_number TEXT NOT NULL,
                    caste TEXT,
                    previous_college TEXT,
                    course_interest TEXT,
                    assigned_to TEXT,
                    status TEXT DEFAULT 'Pending',
                    latest_remark TEXT DEFAULT '',
                    last_called_date TEXT,
                    email TEXT,
                    address TEXT,
                    updated_at TEXT
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS call_logs (
                    id SERIAL PRIMARY KEY,
                    student_id INTEGER REFERENCES students(id) ON DELETE CASCADE,
                    student_name TEXT,
                    faculty_username TEXT,
                    faculty_name TEXT,
                    status TEXT,
                    remark TEXT,
                    call_date TEXT,
                    timestamp TEXT
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS idx_students_assigned ON students(assigned_to)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_call_logs_date ON call_logs(call_date)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_call_logs_faculty ON call_logs(faculty_username)")

            cutoff = (now_ist() - timedelta(days=14)).strftime("%Y-%m-%d %H:%M:%S")
            cur.execute("DELETE FROM sessions WHERE created_at < %s", (cutoff,))

            cur.execute("SELECT COUNT(*) FROM users WHERE LOWER(username)='admin'")
            if cur.fetchone()[0] == 0:
                cur.execute("""
                    INSERT INTO users(username,full_name,department,password,role,created_at)
                    VALUES(%s,%s,%s,%s,%s,%s)
                """, (
                    "admin", "Head of Department", "Commerce & Computer Science",
                    "admin", "HOD", now_ist_str()
                ))
    return True


def clean_phone(value):
    raw = str(value or "").strip()
    if re.fullmatch(r"\d+\.0+", raw):
        raw = raw.split(".")[0]
    digits = re.sub(r"[^\d+]", "", raw)
    if digits.count("+") > 1:
        digits = digits.replace("+", "")
    only_nums = re.sub(r"\D", "", digits)
    if len(only_nums) == 12 and only_nums.startswith("91"):
        return "+91" + only_nums[2:]
    if len(only_nums) == 10:
        return only_nums
    return digits


def tel_href(phone):
    return "tel:" + re.sub(r"[^\d+]", "", str(phone or ""))


def create_session(username):
    token = secrets.token_urlsafe(32)
    db_execute(
        "INSERT INTO sessions(token,username,created_at) VALUES(?,?,?)",
        (token, username, now_ist_str()),
    )
    return token


@st.cache_data(ttl=120, show_spinner=False)
def restore_session(token):
    if not token:
        return None
    return db_execute("""
        SELECT u.username,u.full_name,u.role
        FROM sessions s JOIN users u ON s.username=u.username
        WHERE s.token=? AND u.is_active=1
    """, (token,), fetch="one")


def logout():
    token = str(st.query_params.get("session", ""))
    if token:
        db_execute("DELETE FROM sessions WHERE token=?", (token,))
    restore_session.clear()
    st.query_params.clear()
    for key in ("authenticated", "username", "full_name", "role", "active_student_id"):
        st.session_state[key] = False if key == "authenticated" else ""
    st.rerun()


def save_student(student_id, values, assigned_to=None):
    now = now_ist_str()
    if student_id is None:
        db_execute("""
            INSERT INTO students
            (student_name,phone_number,caste,previous_college,course_interest,
             assigned_to,status,latest_remark,email,address,updated_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?)
        """, (*values[:5], assigned_to, "Pending", "", values[5], values[6], now))
    else:
        db_execute("""
            UPDATE students SET student_name=?,phone_number=?,caste=?,
            previous_college=?,course_interest=?,email=?,address=?,updated_at=?
            WHERE id=?
        """, (*values[:5], values[5], values[6], now, int(student_id)))
    clear_data_cache()


def student_form(prefix, existing=None, assigned_to=None):
    """Reusable add/edit form with duplicate check. Returns True after a successful save."""
    existing = existing or {}
    is_edit = existing.get("id") is not None
    with st.form(f"{prefix}_{'edit' if is_edit else 'add'}", clear_on_submit=not is_edit):
        c1, c2 = st.columns(2)
        with c1:
            name = st.text_input("Student Full Name", value=str(existing.get("student_name") or ""))
            phone = st.text_input("Phone Number", value=str(existing.get("phone_number") or ""))
            email = st.text_input("Email (optional)", value=str(existing.get("email") or ""))
            caste = st.text_input("Caste / Category", value=str(existing.get("caste") or "Not Specified"))
        with c2:
            college = st.text_input("Previous College", value=str(existing.get("previous_college") or "Not Specified"))
            current_course = str(existing.get("course_interest") or "Other")
            course_list = COURSE_OPTIONS.copy()
            if current_course not in course_list:
                course_list.append(current_course)
            course = st.selectbox("Course Interest", course_list, index=course_list.index(current_course))
            address = st.text_area("Address (optional)", value=str(existing.get("address") or ""), height=90)
        submitted = st.form_submit_button(
            "💾 Update Student Information" if is_edit else "➕ Add Student",
            type="primary", use_container_width=True,
        )
        if submitted:
            phone_clean = clean_phone(phone)
            if not name.strip():
                st.error("Student name is required.")
                return False
            if len(re.sub(r"\D", "", phone_clean)) < 10:
                st.error("Please enter a valid phone number (at least 10 digits).")
                return False

            if not is_edit:
                dup = db_execute(
                    "SELECT id, student_name FROM students WHERE phone_number=?",
                    (phone_clean,),
                    fetch="one",
                )
                if dup:
                    st.error(f"A student with this phone number already exists: #{dup[0]} — {dup[1]}.")
                    return False

            values = (
                name.strip(), phone_clean, caste.strip() or "Not Specified",
                college.strip() or "Not Specified", course, email.strip(), address.strip()
            )
            try:
                save_student(existing.get("id") if is_edit else None, values, assigned_to)
                st.success("Student information updated." if is_edit else "New student added successfully.")
                return True
            except Exception as exc:
                st.error(f"Could not save student: {exc}")
    return False


def export_excel(sheets):
    output = io.BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        for sheet_name, frame in sheets.items():
            safe_name = re.sub(r"[\[\]:*?/\\]", "_", sheet_name)[:31]
            frame.to_excel(writer, sheet_name=safe_name, index=False)
            ws = writer.sheets[safe_name]
            ws.freeze_panes = "A2"
            ws.auto_filter.ref = ws.dimensions
            for column_cells in ws.columns:
                max_len = max((len(str(cell.value or "")) for cell in column_cells), default=10)
                ws.column_dimensions[column_cells[0].column_letter].width = min(max(max_len + 2, 12), 40)
    output.seek(0)
    return output.getvalue()


init_db()

# =============================================================================
# SESSION / LOGIN
# =============================================================================
for key, default in {
    "authenticated": False, "username": "", "full_name": "", "role": "",
    "active_student_id": None, "show_staff_passwords": False,
}.items():
    if key not in st.session_state:
        st.session_state[key] = default

if not st.session_state.authenticated:
    restored = restore_session(str(st.query_params.get("session", "")))
    if restored:
        st.session_state.authenticated = True
        st.session_state.username, st.session_state.full_name, st.session_state.role = restored
    elif st.query_params.get("session"):
        st.query_params.clear()

if not st.session_state.authenticated:
    _, center, _ = st.columns([1, 1.4, 1])
    with center:
        header("🎓 Student CRM", "Centralized student outreach, calling and admission activity tracker")
        with st.form("login_form"):
            username = st.text_input("Username").strip().lower()
            password = st.text_input("Password", type="password")
            submit = st.form_submit_button("Sign In", type="primary", use_container_width=True)
            if submit:
                user = db_execute("""
                    SELECT username,full_name,role,is_active,password FROM users
                    WHERE LOWER(username)=?
                """, (username,), fetch="one")
                if user and user[3] == 1 and str(user[4]) == password:
                    token = create_session(user[0])
                    st.query_params["session"] = token
                    st.session_state.authenticated = True
                    st.session_state.username, st.session_state.full_name, st.session_state.role = user[:3]
                    st.rerun()
                elif user and user[3] == 0:
                    st.error("This account is deactivated. Please contact the HOD.")
                else:
                    st.error("Invalid username or password.")
        st.caption("First-time default administrator login: admin / admin. Change this password after signing in.")
    st.stop()

# =============================================================================
# NAVIGATION & SELF-SERVICE PASSWORD CHANGE
# =============================================================================
with st.sidebar:
    st.markdown(f"### 👤 {st.session_state.full_name}")
    st.caption(f"Role: **{st.session_state.role}** | ID: `{st.session_state.username}`")
    st.divider()
    if st.session_state.role == "HOD":
        menu = st.radio("HOD Control Panel", [
            "📊 Meeting & Daily Activity Report",
            "📤 Upload Master Student Sheet",
            "➕ Add / Edit Students",
            "🎯 Assign, Revoke & Balance Workload",
            "👥 Manage Faculty Profiles",
            "🗂️ Master Student Database & Cleanup",
            "📑 Reports & Excel Export",
        ])
    else:
        menu = st.radio("Faculty Workspace", [
            "📞 My Assigned Students & Calls",
            "➕ Add / Edit Students",
            "🕒 My Daily Call Log",
        ])
    st.divider()
    with st.expander("🔑 Change My Password"):
        with st.form("self_change_pwd", clear_on_submit=True):
            old_pwd = st.text_input("Current Password", type="password")
            new_pwd = st.text_input("New Password", type="password")
            confirm_pwd = st.text_input("Confirm New Password", type="password")
            if st.form_submit_button("Update My Password", use_container_width=True):
                row = db_execute(
                    "SELECT password FROM users WHERE username=?",
                    (st.session_state.username,),
                    fetch="one",
                )
                if not row or str(row[0]) != old_pwd:
                    st.error("Current password is incorrect.")
                elif len(new_pwd) < 4:
                    st.error("New password must be at least 4 characters.")
                elif new_pwd != confirm_pwd:
                    st.error("New passwords do not match.")
                else:
                    db_execute(
                        "UPDATE users SET password=? WHERE username=?",
                        (new_pwd, st.session_state.username),
                    )
                    clear_data_cache()
                    st.success("Password updated!")

    if st.button("🔄 Refresh Data", use_container_width=True):
        clear_data_cache()
        st.rerun()
    if st.button("🚪 Logout", use_container_width=True):
        logout()

# =============================================================================
# HOD / ADMIN PAGES
# =============================================================================
if st.session_state.role == "HOD":
    if menu == "📊 Meeting & Daily Activity Report":
        header("📊 HOD Meeting & Faculty Performance Dashboard",
               "Student status, daily remarks and faculty-wise activity")
        students = cached_query("SELECT * FROM students")
        logs = cached_query("SELECT * FROM call_logs")
        faculties = cached_query(
            "SELECT username,full_name FROM users WHERE role='Faculty'"
        )
        if students.empty:
            st.info("No student records yet. Add students or upload a CSV sheet.")
        else:
            today = today_ist_str()
            m1, m2, m3, m4, m5 = st.columns(5)
            m1.metric("Total Students", len(students))
            m2.metric("Calls Today", int((logs.call_date == today).sum()) if not logs.empty else 0)
            m3.metric("Interested", int((students.status == "Interested").sum()))
            m4.metric("Not Interested", int((students.status == "Not Interested").sum()))
            m5.metric("Confirmed", int((students.status == "Confirm").sum()))
            st.divider()
            st.subheader("Faculty-wise Student Status")
            assigned = students[students.assigned_to.fillna("").str.strip() != ""]
            if not assigned.empty:
                pivot = pd.crosstab(assigned.assigned_to, assigned.status)
                for status in STATUS_OPTIONS:
                    if status not in pivot:
                        pivot[status] = 0
                pivot["Total Assigned"] = pivot[STATUS_OPTIONS].sum(axis=1)
                pivot["Calls Completed"] = pivot["Total Assigned"] - pivot["Pending"]
                names = dict(zip(faculties.username, faculties.full_name))
                pivot.index = [f"{names.get(x, x)} ({x})" for x in pivot.index]
                st.dataframe(pivot[["Total Assigned", "Calls Completed"] + STATUS_OPTIONS],
                             use_container_width=True)
            else:
                st.info("No students assigned to faculty members yet.")
            st.divider()
            st.subheader("📅 Daily Faculty Call Activity & Remarks")
            f1, f2 = st.columns(2)
            selected_date = f1.date_input("Select Activity Date", value=now_ist().date())
            faculty_options = ["All Faculties"] + faculties.username.tolist()
            selected_faculty = f2.selectbox("Filter by Faculty", faculty_options)
            if not logs.empty:
                filtered = logs[logs.call_date == selected_date.strftime("%Y-%m-%d")]
                if selected_faculty != "All Faculties":
                    filtered = filtered[filtered.faculty_username == selected_faculty]
                if filtered.empty:
                    st.info("No calls logged for the selected date and faculty.")
                else:
                    st.dataframe(filtered[["timestamp", "faculty_name", "student_name", "status", "remark"]],
                                 use_container_width=True, hide_index=True)
            else:
                st.info("No call activity recorded yet.")

    elif menu == "📤 Upload Master Student Sheet":
        header("📤 Upload Master Student Data", "Import student CSV or Excel files with duplicate checks")
        sample = pd.DataFrame({
            "student_name": ["Aarav Sharma", "Sneha Patil"],
            "phone_number": ["9876543210", "9123456780"],
            "caste": ["Open", "OBC"],
            "previous_college": ["ABC Junior College", "XYZ College"],
            "course_interest": ["BCA", "BBA"],
            "email": ["aarav@example.com", "sneha@example.com"],
            "address": ["Latur", "Latur"],
        })
        st.download_button("📥 Download Sample CSV Template",
                           sample.to_csv(index=False).encode("utf-8"),
                           "student_master_template.csv", "text/csv")
        uploaded = st.file_uploader("Upload Student File (CSV or Excel)", type=["csv", "xlsx", "xls"])
        if uploaded:
            try:
                if uploaded.name.lower().endswith((".xlsx", ".xls")):
                    df = pd.read_excel(uploaded, dtype=str).fillna("")
                else:
                    try:
                        df = pd.read_csv(uploaded, dtype=str, encoding="utf-8-sig").fillna("")
                    except UnicodeDecodeError:
                        uploaded.seek(0)
                        df = pd.read_csv(uploaded, dtype=str, encoding="latin1").fillna("")

                df.columns = [str(c).strip().lower().replace(" ", "_") for c in df.columns]
                if not {"student_name", "phone_number"}.issubset(df.columns):
                    st.error("File must include `student_name` and `phone_number` columns.")
                else:
                    skip_duplicates = st.checkbox("Skip duplicate phone numbers", value=True)
                    st.write(f"Preview: {len(df)} rows")
                    st.dataframe(df.head(10), use_container_width=True, hide_index=True)
                    if st.button("✅ Import Students", type="primary"):
                        existing_phones = set()
                        if skip_duplicates:
                            rows = db_execute("SELECT phone_number FROM students", fetch="all") or []
                            existing_phones = {clean_phone(b) for (b,) in rows}
                        inserted = skipped = 0
                        now = now_ist_str()
                        rows_to_insert = []
                        for _, row in df.iterrows():
                            name = str(row.get("student_name", "")).strip()
                            phone = clean_phone(row.get("phone_number", ""))
                            if not name or len(re.sub(r"\D", "", phone)) < 10:
                                skipped += 1
                                continue
                            if skip_duplicates and phone in existing_phones:
                                skipped += 1
                                continue
                            course = str(row.get("course_interest", "Other")).strip().upper() or "OTHER"
                            course = course if course in COURSE_OPTIONS[:3] else ("Other" if course == "OTHER" else f"Other ({course})")
                            rows_to_insert.append((
                                name, phone, str(row.get("caste", "")).strip() or "Not Specified",
                                str(row.get("previous_college", "")).strip() or "Not Specified",
                                course, str(row.get("email", "")).strip(), str(row.get("address", "")).strip(), now
                            ))
                            existing_phones.add(phone)
                            inserted += 1
                        if rows_to_insert:
                            db_executemany("""
                                INSERT INTO students(student_name,phone_number,caste,previous_college,
                                course_interest,email,address,status,updated_at)
                                VALUES(?,?,?,?,?,?,?,'Pending',?)
                            """, rows_to_insert)
                        clear_data_cache()
                        st.success(f"Imported {inserted} students; skipped {skipped} invalid/duplicate rows.")
            except Exception as exc:
                st.error(f"File import failed: {exc}")

    elif menu == "➕ Add / Edit Students":
        header("➕ Add or Edit Student Information",
               "Register walk-in/new students or update existing student details")
        tab_add, tab_edit = st.tabs(["➕ Add New Student", "✏️ Edit Existing Student"])
        with tab_add:
            if student_form("admin_student"):
                st.rerun()
        with tab_edit:
            df = cached_query("SELECT * FROM students ORDER BY student_name")
            if df.empty:
                st.info("No students available to edit.")
            else:
                options = {f"#{r.id} — {r.student_name} ({r.phone_number})": r.id
                           for r in df.itertuples()}
                selected_label = st.selectbox("Choose Student", list(options))
                selected = df[df.id == options[selected_label]].iloc[0].to_dict()
                if student_form("admin_edit_student", selected):
                    st.rerun()

    elif menu == "🎯 Assign, Revoke & Balance Workload":
        header("🎯 Fair Workload Assignment & Revocation",
               "View live faculty loads, assign fairly, or revoke/transfer leads cleanly")
        faculty = cached_query(
            "SELECT username,full_name FROM users WHERE role='Faculty' AND is_active=1 ORDER BY full_name"
        )
        all_students = cached_query("SELECT * FROM students ORDER BY id ASC")

        if faculty.empty:
            st.warning("Create at least one active Faculty profile first.")
        else:
            st.subheader("📊 Current Faculty Workload Balance")
            assigned_df = all_students[all_students.assigned_to.fillna("").str.strip() != ""]
            load_rows = []
            for r in faculty.itertuples():
                f_sub = assigned_df[assigned_df.assigned_to == r.username]
                total_cnt = len(f_sub)
                pend_cnt = int((f_sub.status == "Pending").sum())
                done_cnt = total_cnt - pend_cnt
                load_rows.append({
                    "Faculty": f"{r.full_name} ({r.username})",
                    "username": r.username,
                    "Total Assigned": total_cnt,
                    "Pending Calls": pend_cnt,
                    "Completed Calls": done_cnt,
                    "Interested / Confirm": int(f_sub.status.isin(["Interested", "Confirm"]).sum()),
                })
            load_df = pd.DataFrame(load_rows).sort_values(["Pending Calls", "Total Assigned"], ascending=[True, True])
            st.dataframe(
                load_df[["Faculty", "Total Assigned", "Pending Calls", "Completed Calls", "Interested / Confirm"]],
                use_container_width=True, hide_index=True
            )

            unassigned = all_students[all_students.assigned_to.fillna("").str.strip() == ""]
            m1, m2, m3 = st.columns(3)
            m1.metric("Total Students", len(all_students))
            m2.metric("Assigned", len(assigned_df))
            m3.metric("Unassigned Pool", len(unassigned))

            st.divider()
            tab_fair, tab_group, tab_revoke = st.tabs([
                "⚖️ Fair Load-Balanced Assign",
                "🎯 Filter & Assign Group",
                "↩️ Revoke / Transfer Assigned Students",
            ])

            with tab_fair:
                st.markdown(
                    "**How Fair Balancing Works:** Students are assigned one-by-one to whichever selected "
                    "faculty member currently has the **lowest Pending workload**, bringing all selected faculty "
                    "to an equal call count."
                )
                if unassigned.empty:
                    st.success("All students are currently assigned.")
                else:
                    labels = {r.username: f"{r.full_name} ({r.username})" for r in faculty.itertuples()}
                    selected_faculties = st.multiselect(
                        "Select active faculty to balance",
                        faculty.username.tolist(),
                        default=faculty.username.tolist(),
                        format_func=lambda x: labels.get(x, x),
                        key="fair_fac_select",
                    )
                    max_assign = st.number_input(
                        "How many unassigned students to distribute now?",
                        min_value=1, max_value=len(unassigned), value=len(unassigned),
                        key="fair_limit",
                    )
                    if st.button("⚖️ Balance & Assign Fairly", type="primary", use_container_width=True):
                        if not selected_faculties:
                            st.error("Select at least one faculty member.")
                        else:
                            pending_counts = {
                                u: int(((assigned_df.assigned_to == u) & (assigned_df.status == "Pending")).sum())
                                for u in selected_faculties
                            }
                            total_counts = {
                                u: int((assigned_df.assigned_to == u).sum())
                                for u in selected_faculties
                            }
                            ids_to_assign = unassigned.id.head(int(max_assign)).tolist()
                            now = now_ist_str()
                            updates = []
                            for sid in ids_to_assign:
                                chosen = min(selected_faculties, key=lambda u: (pending_counts[u], total_counts[u]))
                                updates.append((chosen, now, int(sid)))
                                pending_counts[chosen] += 1
                                total_counts[chosen] += 1

                            db_executemany(
                                "UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                updates,
                            )
                            clear_data_cache()
                            st.success(f"Fairly balanced {len(updates)} students across {len(selected_faculties)} faculty members.")
                            st.rerun()

            with tab_group:
                if unassigned.empty:
                    st.success("All students are currently assigned.")
                else:
                    c1, c2, c3 = st.columns(3)
                    colleges = ["All"] + sorted(unassigned.previous_college.fillna("Not Specified").unique().tolist())
                    courses = ["All"] + sorted(unassigned.course_interest.fillna("Other").unique().tolist())
                    castes = ["All"] + sorted(unassigned.caste.fillna("Not Specified").unique().tolist())
                    college = c1.selectbox("Previous College", colleges)
                    course = c2.selectbox("Course", courses)
                    caste = c3.selectbox("Caste / Category", castes)
                    view = unassigned.copy()
                    if college != "All": view = view[view.previous_college == college]
                    if course != "All": view = view[view.course_interest == course]
                    if caste != "All": view = view[view.caste == caste]
                    st.dataframe(view[["id", "student_name", "phone_number", "course_interest", "caste", "previous_college"]],
                                 use_container_width=True, hide_index=True)
                    faculty_map = {
                        f"{r.full_name} ({r.username}) — Pending: {int(((assigned_df.assigned_to == r.username) & (assigned_df.status == 'Pending')).sum())}": r.username
                        for r in faculty.itertuples()
                    }
                    if not view.empty:
                        target = st.selectbox("Assign to Faculty", list(faculty_map))
                        limit = st.number_input("Number of students", 1, len(view), len(view))
                        if st.button("✅ Assign Selected Group", type="primary"):
                            ids = view.id.head(int(limit)).tolist()
                            now = now_ist_str()
                            db_executemany("UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                           [(faculty_map[target], now, int(i)) for i in ids])
                            clear_data_cache()
                            st.success(f"Assigned {len(ids)} students.")
                            st.rerun()

            with tab_revoke:
                st.markdown(
                    "Pull back uncalled/pending or specific students from a faculty member to return them "
                    "to the **Unassigned Pool** or transfer them directly to another faculty member."
                )
                all_fac_users = cached_query("SELECT username,full_name,is_active FROM users WHERE role='Faculty'")
                if assigned_df.empty:
                    st.info("No students are currently assigned to any faculty member.")
                else:
                    fac_name_map = {
                        r.username: f"{r.full_name} ({r.username}){'' if r.is_active else ' [Inactive]'}"
                        for r in all_fac_users.itertuples()
                    }
                    assigned_usernames = sorted(assigned_df.assigned_to.unique().tolist())
                    from_fac = st.selectbox(
                        "1. Select Faculty to Revoke From",
                        assigned_usernames,
                        format_func=lambda u: fac_name_map.get(u, u),
                    )
                    fac_students = assigned_df[assigned_df.assigned_to == from_fac].copy()

                    r1, r2 = st.columns(2)
                    revoke_status_filter = r1.multiselect(
                        "2. Filter by Call Status",
                        STATUS_OPTIONS,
                        default=["Pending"],
                        help="By default only 'Pending' (uncalled) students are selected so completed work isn't disrupted.",
                    )
                    revoke_mode = r2.radio(
                        "3. Selection Mode",
                        ["Bulk by Count / Filter", "Pick Specific Students"],
                        horizontal=True,
                    )

                    if revoke_status_filter:
                        fac_students = fac_students[fac_students.status.isin(revoke_status_filter)]

                    if fac_students.empty:
                        st.info("No students match the selected status for this faculty.")
                    else:
                        if revoke_mode == "Pick Specific Students":
                            student_choices = {
                                f"#{r.id} — {r.student_name} ({r.phone_number}) [{r.status}]": int(r.id)
                                for r in fac_students.itertuples()
                            }
                            picked_labels = st.multiselect(
                                f"Select students to revoke ({len(fac_students)} matching)",
                                list(student_choices.keys()),
                            )
                            selected_revoke_ids = [student_choices[lbl] for lbl in picked_labels]
                        else:
                            st.dataframe(
                                fac_students[["id", "student_name", "phone_number", "course_interest", "status", "latest_remark"]],
                                use_container_width=True, hide_index=True,
                            )
                            revoke_count = st.number_input(
                                "How many students to revoke (from bottom/newest of list)?",
                                min_value=1, max_value=len(fac_students), value=len(fac_students),
                            )
                            selected_revoke_ids = fac_students.id.tail(int(revoke_count)).astype(int).tolist()

                        dest_options = {"↩️ Return to Unassigned Pool": None}
                        for r in faculty.itertuples():
                            if r.username != from_fac:
                                dest_options[f"➡️ Transfer directly to {r.full_name} ({r.username})"] = r.username

                        dest_choice = st.selectbox("4. Destination for Revoked Students", list(dest_options.keys()))

                        if st.button(
                            f"Confirm Action ({len(selected_revoke_ids)} students)",
                            type="primary",
                            disabled=len(selected_revoke_ids) == 0,
                        ):
                            now = now_ist_str()
                            dest_user = dest_options[dest_choice]
                            db_executemany(
                                "UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                [(dest_user, now, int(sid)) for sid in selected_revoke_ids],
                            )
                            clear_data_cache()
                            action_word = "returned to Unassigned Pool" if dest_user is None else f"transferred to {dest_user}"
                            st.success(f"{len(selected_revoke_ids)} student(s) {action_word}.")
                            st.rerun()

    elif menu == "👥 Manage Faculty Profiles":
        header("👥 Manage Faculty Profiles", "Create staff accounts, view/reset passwords and manage or delete accounts")
        left, right = st.columns([1, 1.5])
        with left:
            st.subheader("➕ Create Faculty Account")
            with st.form("create_faculty", clear_on_submit=True):
                full_name = st.text_input("Faculty Full Name")
                username = st.text_input("Login Username").strip().lower()
                department = st.text_input("Department", value="BBA / BCA / BCOM")
                password = st.text_input("Password", type="password")
                create = st.form_submit_button("Create Faculty", type="primary", use_container_width=True)
                if create:
                    if not full_name.strip() or not username or not password:
                        st.error("Name, username and password are required.")
                    elif not re.fullmatch(r"[a-z0-9_.-]+", username):
                        st.error("Username can only contain lowercase letters, numbers, dots, hyphens, or underscores.")
                    else:
                        try:
                            db_execute("""
                                INSERT INTO users(username,full_name,department,password,role,created_at)
                                VALUES(?,?,?,?, 'Faculty',?)
                            """, (username, full_name.strip(), department.strip(), password,
                                  now_ist_str()))
                            clear_data_cache()
                            st.success("Faculty account created.")
                            st.rerun()
                        except psycopg2.errors.UniqueViolation:
                            st.error("That username already exists.")
            st.divider()
            st.subheader("🔑 Reset Password")
            users = cached_query("SELECT username,full_name,role FROM users")
            user_map = {f"{r.full_name} ({r.username}) [{r.role}]": r.username for r in users.itertuples()}
            if user_map:
                with st.form("reset_password"):
                    target_user = st.selectbox("Select Account", list(user_map))
                    new_password = st.text_input("New Password", type="password")
                    reset = st.form_submit_button("Update Password")
                    if reset:
                        if not new_password:
                            st.error("Enter a new password.")
                        else:
                            db_execute("UPDATE users SET password=? WHERE username=?",
                                       (new_password, user_map[target_user]))
                            clear_data_cache()
                            restore_session.clear()
                            st.success("Password updated.")
        with right:
            h_col, eye_col = st.columns([3, 1.4])
            with h_col:
                st.subheader("📋 Staff Accounts")
            with eye_col:
                eye_label = "🙈 Hide Passwords" if st.session_state.show_staff_passwords else "👁️ Show Passwords"
                if st.button(eye_label, key="toggle_pwd_eye", use_container_width=True):
                    st.session_state.show_staff_passwords = not st.session_state.show_staff_passwords
                    st.rerun()

            staff = cached_query(
                "SELECT id,username,full_name,department,password,role,is_active,created_at FROM users ORDER BY id"
            )
            display_staff = staff.copy()
            if not st.session_state.show_staff_passwords:
                display_staff["password"] = display_staff["password"].apply(
                    lambda p: "•" * max(len(str(p or "")), 6)
                )
            display_staff["status"] = display_staff["is_active"].apply(lambda x: "Active" if x else "Inactive")
            st.dataframe(
                display_staff[["id", "username", "full_name", "department", "password", "role", "status", "created_at"]],
                use_container_width=True,
                hide_index=True,
            )

            faculty_only = staff[staff.role == "Faculty"]
            if not faculty_only.empty:
                st.divider()
                tab_status, tab_delete_fac = st.tabs([
                    "🔄 Activate / Deactivate Faculty",
                    "🗑️ Delete Faculty Account",
                ])

                with tab_status:
                    toggle_map = {
                        f"{r.full_name} ({r.username}) — {'Active' if r.is_active else 'Inactive'}":
                        (r.username, int(r.is_active)) for r in faculty_only.itertuples()
                    }
                    choice = st.selectbox("Select Faculty Account", list(toggle_map), key="toggle_fac_sel")
                    target, active = toggle_map[choice]
                    release_on_deactivate = st.checkbox(
                        "Also revoke their Pending students back to Unassigned Pool upon deactivation",
                        value=True,
                    ) if active else False
                    if st.button("Deactivate Account" if active else "Activate Account"):
                        db_execute("UPDATE users SET is_active=? WHERE username=?",
                                   (0 if active else 1, target))
                        if active == 1:
                            db_execute("DELETE FROM sessions WHERE username=?", (target,))
                            if release_on_deactivate:
                                db_execute(
                                    "UPDATE students SET assigned_to=NULL,updated_at=? WHERE assigned_to=? AND status='Pending'",
                                    (now_ist_str(), target),
                                )
                        clear_data_cache()
                        restore_session.clear()
                        st.success("Faculty account status updated.")
                        st.rerun()

                with tab_delete_fac:
                    del_fac_map = {
                        f"{r.full_name} ({r.username}) — {'Active' if r.is_active else 'Inactive'}":
                        (r.username, r.full_name) for r in faculty_only.itertuples()
                    }
                    del_choice = st.selectbox("Select Faculty to Delete Permanently", list(del_fac_map), key="del_fac_sel")
                    del_username, del_fullname = del_fac_map[del_choice]

                    cnt_row = db_execute(
                        "SELECT COUNT(*) FROM students WHERE assigned_to=?",
                        (del_username,),
                        fetch="one",
                    )
                    assigned_cnt = cnt_row[0] if cnt_row else 0

                    st.warning(
                        f"You are about to permanently delete **{del_fullname}** (`{del_username}`). "
                        f"They currently have **{assigned_cnt}** assigned student(s)."
                    )
                    unassign_before_del = st.checkbox(
                        "Return their assigned students to the Unassigned Pool (recommended so leads aren't orphaned)",
                        value=True,
                        key="unassign_on_fac_del",
                    )
                    confirm_fac_del = st.checkbox(
                        f"Yes, permanently delete faculty account '{del_username}'",
                        key="confirm_fac_del_chk",
                    )
                    if st.button(
                        "🗑️ Delete Faculty Permanently",
                        type="primary",
                        disabled=not confirm_fac_del,
                    ):
                        now = now_ist_str()
                        if unassign_before_del:
                            db_execute(
                                "UPDATE students SET assigned_to=NULL,updated_at=? WHERE assigned_to=?",
                                (now, del_username),
                            )
                        db_execute("DELETE FROM sessions WHERE username=?", (del_username,))
                        db_execute("DELETE FROM users WHERE username=? AND role='Faculty'", (del_username,))
                        clear_data_cache()
                        restore_session.clear()
                        st.success(f"Faculty account '{del_fullname}' ({del_username}) has been permanently deleted.")
                        st.rerun()

    elif menu == "🗂️ Master Student Database & Cleanup":
        header("🗂️ Master Student Database & Bulk Cleanup",
               "Search, filter, edit, reassign, or safely purge unwanted/Not Interested records")
        df = cached_query("""
            SELECT s.*,u.full_name AS faculty_name
            FROM students s LEFT JOIN users u ON s.assigned_to=u.username
            ORDER BY s.id DESC
        """)
        if df.empty:
            st.info("No student records found.")
        else:
            a, b, c = st.columns(3)
            query = a.text_input("Search name, phone or college")
            status_filter = b.selectbox("Status", ["All"] + STATUS_OPTIONS)
            faculty_filter = c.selectbox(
                "Faculty", ["All", "Unassigned"] + sorted(df.faculty_name.dropna().unique().tolist())
            )
            view = df.copy()
            if query:
                q = query.lower()
                view = view[
                    view.student_name.fillna("").str.lower().str.contains(q, regex=False)
                    | view.phone_number.fillna("").str.lower().str.contains(q, regex=False)
                    | view.previous_college.fillna("").str.lower().str.contains(q, regex=False)
                ]
            if status_filter != "All": view = view[view.status == status_filter]
            if faculty_filter == "Unassigned": view = view[view.assigned_to.fillna("").str.strip() == ""]
            elif faculty_filter != "All": view = view[view.faculty_name == faculty_filter]

            st.caption(f"Showing **{len(view)}** of **{len(df)}** total student records")
            st.download_button("📥 Export Current Filtered View to CSV",
                               view.to_csv(index=False).encode("utf-8"),
                               f"student_database_{today_ist_str()}.csv", "text/csv")
            st.dataframe(view, use_container_width=True, hide_index=True)

            st.divider()
            tab_edit_single, tab_bulk_clean, tab_reassign = st.tabs([
                "✏️ Edit / Delete Single Student",
                "🧹 Bulk Cleanup (Not Interested / Filtered)",
                "🔁 Reassign Filtered Students",
            ])

            with tab_edit_single:
                if view.empty:
                    st.info("No students match the current filter.")
                else:
                    edit_options = {f"#{r.id} — {r.student_name} ({r.phone_number}) [{r.status}]": r.id
                                    for r in view.itertuples()}
                    selected_label = st.selectbox("Select a student", list(edit_options))
                    selected_id = edit_options[selected_label]
                    selected_row = df[df.id == selected_id].iloc[0].to_dict()

                    with st.expander("✏️ Edit Student Details", expanded=True):
                        if student_form("master_edit_student", selected_row):
                            st.rerun()

                    with st.expander("🗑️ Delete This Student"):
                        st.warning(f"This will permanently delete **{selected_row['student_name']}** and their call logs.")
                        confirm_del = st.checkbox("Yes, permanently delete this student", key=f"del_chk_{selected_id}")
                        if st.button("Delete Student Permanently", type="primary", disabled=not confirm_del):
                            db_execute("DELETE FROM students WHERE id=?", (int(selected_id),))
                            clear_data_cache()
                            st.success("Student record deleted.")
                            st.rerun()

            with tab_bulk_clean:
                st.markdown(
                    "Remove unwanted records (such as **Not Interested** leads or duplicate/invalid uploads) in bulk. "
                    "We recommend downloading a CSV backup before permanently deleting records."
                )
                cleanup_mode = st.radio(
                    "Choose Cleanup Scope",
                    [
                        "All 'Not Interested' Students",
                        "All Students Currently Matching Above Table Filters",
                        "Pick Specific Students to Delete",
                    ],
                )

                if cleanup_mode == "All 'Not Interested' Students":
                    target_del_df = df[df.status == "Not Interested"].copy()
                elif cleanup_mode == "All Students Currently Matching Above Table Filters":
                    target_del_df = view.copy()
                else:
                    pick_map = {
                        f"#{r.id} — {r.student_name} ({r.phone_number}) [{r.status}]": int(r.id)
                        for r in view.itertuples()
                    }
                    picked_del_labels = st.multiselect(
                        "Select specific students to delete",
                        list(pick_map.keys()),
                    )
                    picked_del_ids = [pick_map[l] for l in picked_del_labels]
                    target_del_df = df[df.id.isin(picked_del_ids)].copy()

                if target_del_df.empty:
                    st.info("No records selected for deletion under this scope.")
                else:
                    st.warning(f"**{len(target_del_df)} student record(s)** and their associated call logs will be permanently deleted.")
                    st.dataframe(
                        target_del_df[["id", "student_name", "phone_number", "course_interest", "status", "latest_remark"]],
                        use_container_width=True, hide_index=True,
                    )
                    b1, b2 = st.columns(2)
                    b1.download_button(
                        "💾 Download Backup CSV Before Deleting",
                        target_del_df.to_csv(index=False).encode("utf-8"),
                        f"Deleted_Backup_{today_ist_str()}.csv",
                        "text/csv",
                        use_container_width=True,
                    )
                    confirm_bulk = st.checkbox(
                        f"I confirm I want to permanently delete these {len(target_del_df)} student record(s).",
                        key="confirm_bulk_delete_chk",
                    )
                    if st.button(
                        f"🗑️ Permanently Delete {len(target_del_df)} Student(s)",
                        type="primary",
                        disabled=not confirm_bulk,
                    ):
                        del_ids = target_del_df.id.astype(int).tolist()
                        db_executemany("DELETE FROM students WHERE id=?", [(i,) for i in del_ids])
                        clear_data_cache()
                        st.success(f"Permanently deleted {len(del_ids)} student record(s).")
                        st.rerun()

            with tab_reassign:
                active_faculty = cached_query(
                    "SELECT username,full_name FROM users WHERE role='Faculty' AND is_active=1"
                )
                reassignment = {"Unassign (Return to Pool)": None}
                for r in active_faculty.itertuples():
                    reassignment[f"{r.full_name} ({r.username})"] = r.username
                target_label = st.selectbox("New assignment for all filtered students above", list(reassignment))
                if st.button("Apply Reassignment to Filtered List", type="primary"):
                    if view.empty:
                        st.warning("No filtered students to reassign.")
                    else:
                        now = now_ist_str()
                        db_executemany("UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                       [(reassignment[target_label], now, int(i)) for i in view.id])
                        clear_data_cache()
                        st.success(f"Updated {len(view)} student assignments.")
                        st.rerun()

    elif menu == "📑 Reports & Excel Export":
        header("📑 Reports & Excel Export",
               "Create printable filtered reports and download multi-sheet Excel workbooks")
        students = cached_query("""
            SELECT s.id,s.student_name,s.phone_number,s.email,s.address,s.caste,
                   s.previous_college,s.course_interest,s.status,s.assigned_to,
                   u.full_name AS faculty_name,s.latest_remark,s.last_called_date,s.updated_at
            FROM students s LEFT JOIN users u ON s.assigned_to=u.username
        """)
        logs = cached_query("SELECT * FROM call_logs ORDER BY id DESC")
        if students.empty:
            st.info("No student data is available for reporting.")
        else:
            st.subheader("Filter Report")
            c1, c2, c3 = st.columns(3)
            courses = ["All"] + sorted(students.course_interest.fillna("Other").unique().tolist())
            statuses = ["All"] + STATUS_OPTIONS
            faculties = ["All", "Unassigned"] + sorted(students.faculty_name.dropna().unique().tolist())
            course_filter = c1.multiselect("Course(s)", courses, default=["All"])
            status_filter = c2.multiselect("Status(es)", statuses, default=["All"])
            faculty_filter = c3.multiselect("Faculty", faculties, default=["All"])
            c4, c5 = st.columns(2)
            college_filter = c4.selectbox(
                "Previous College", ["All"] + sorted(students.previous_college.fillna("Not Specified").unique().tolist())
            )
            caste_filter = c5.selectbox(
                "Caste / Category", ["All"] + sorted(students.caste.fillna("Not Specified").unique().tolist())
            )
            filtered = students.copy()
            if "All" not in course_filter:
                filtered = filtered[filtered.course_interest.isin(course_filter)]
            if "All" not in status_filter:
                filtered = filtered[filtered.status.isin(status_filter)]
            if "All" not in faculty_filter:
                if "Unassigned" in faculty_filter:
                    mask = filtered.faculty_name.isna() | (filtered.faculty_name == "")
                    selected_names = [x for x in faculty_filter if x != "Unassigned"]
                    mask = mask | filtered.faculty_name.isin(selected_names)
                    filtered = filtered[mask]
                else:
                    filtered = filtered[filtered.faculty_name.isin(faculty_filter)]
            if college_filter != "All":
                filtered = filtered[filtered.previous_college == college_filter]
            if caste_filter != "All":
                filtered = filtered[filtered.caste == caste_filter]

            st.divider()
            st.subheader("Report Preview")
            st.metric("Matching Students", len(filtered))
            st.dataframe(filtered, use_container_width=True, hide_index=True)
            st.subheader("Download Excel Reports")
            if filtered.empty:
                st.warning("No matching students for the selected filters.")
            else:
                status_summary = filtered.groupby("status", dropna=False).size().rename("Student Count").reset_index()
                course_summary = filtered.groupby("course_interest", dropna=False).size().rename("Student Count").reset_index()
                faculty_summary = filtered.groupby(["faculty_name", "status"], dropna=False).size().rename("Student Count").reset_index()
                course_status = pd.crosstab(filtered.course_interest, filtered.status).reset_index()
                if not logs.empty:
                    log_report = logs.copy()
                    valid_ids = set(filtered.id.tolist())
                    log_report = log_report[log_report.student_id.isin(valid_ids)]
                else:
                    log_report = pd.DataFrame(columns=[
                        "id", "student_id", "student_name", "faculty_username", "faculty_name",
                        "status", "remark", "call_date", "timestamp"
                    ])
                workbook = export_excel({
                    "Filtered Students": filtered,
                    "Status Summary": status_summary,
                    "Course Summary": course_summary,
                    "Faculty Status": faculty_summary,
                    "Course vs Status": course_status,
                    "Call Activity": log_report,
                })
                st.download_button(
                    "📥 Download Complete Excel Report (.xlsx)",
                    workbook,
                    f"CRM_Report_{today_ist_str()}.xlsx",
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    type="primary",
                    use_container_width=True,
                )
                st.download_button(
                    "📄 Download Filtered Student List (CSV)",
                    filtered.to_csv(index=False).encode("utf-8"),
                    f"Filtered_Students_{today_ist_str()}.csv", "text/csv",
                )
                st.caption("The Excel workbook contains filtered student details, status totals, course totals, faculty-wise status, course-versus-status and related call activity. Use your browser's Print command to print the report preview.")

# =============================================================================
# FACULTY PAGES
# =============================================================================
elif st.session_state.role == "Faculty":
    my_username = st.session_state.username

    @st.fragment
    def render_faculty_calling_workspace():
        df = cached_query(
            "SELECT * FROM students WHERE assigned_to=%s ORDER BY id ASC",
            params=(my_username,)
        )
        if df.empty:
            st.info("No students assigned yet. You can add a new student from the Add / Edit Students page.")
            return

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Assigned Students", len(df))
        c2.metric("Pending", int((df.status == "Pending").sum()))
        c3.metric("Interested", int((df.status == "Interested").sum()))
        c4.metric("Confirmed", int((df.status == "Confirm").sum()))
        f1, f2 = st.columns(2)
        status_filter = f1.selectbox("Filter by Status", ["All"] + STATUS_OPTIONS)
        query = f2.text_input("Search Student or Phone")
        view = df.copy()
        if status_filter != "All": view = view[view.status == status_filter]
        if query:
            q = query.lower()
            view = view[
                view.student_name.fillna("").str.lower().str.contains(q, regex=False)
                | view.phone_number.fillna("").str.lower().str.contains(q, regex=False)
            ]
        st.subheader("📱 Quick Call Directory")
        if view.empty:
            st.info("No matching students.")
        for row in view.itertuples():
            left, right = st.columns([5, 1])
            with left:
                remark = str(row.latest_remark or "").strip()
                st.markdown(
                    f"""<div class="student-card">
                    <div class="student-name">#{row.id} · {row.student_name}</div>
                    <div class="student-meta">Status: <b>{row.status}</b> · Course: <b>{row.course_interest}</b>
                    · College: {row.previous_college or 'Not Specified'} · Category: {row.caste or 'Not Specified'}
                    · Last Called: {row.last_called_date or 'Not called yet'}</div>
                    <div><a class="call-link" href="{tel_href(row.phone_number)}">📞 {row.phone_number}</a></div>
                    <div class="student-meta">Remark: {remark if remark else 'No remark logged yet'}</div>
                    </div>""",
                    unsafe_allow_html=True,
                )
            with right:
                if st.button("✍️ Update", key=f"update_{row.id}", use_container_width=True):
                    st.session_state.active_student_id = int(row.id)
                    st.rerun(scope="fragment")
        st.divider()
        st.subheader("✍️ Log Call & Update Status")
        all_ids = df.id.astype(int).tolist()
        active_id = st.session_state.active_student_id
        if active_id not in all_ids:
            active_id = all_ids[0]
        selected_id = st.selectbox(
            "Select Student", all_ids, index=all_ids.index(active_id),
            format_func=lambda sid: (
                lambda r: f"#{sid} — {r.student_name} ({r.phone_number})"
            )(df[df.id == sid].iloc[0])
        )
        row = df[df.id == selected_id].iloc[0]
        st.markdown(
            f"**Direct Call:** <a class='call-link' href='{tel_href(row.phone_number)}'>📞 Call {row.student_name}</a>",
            unsafe_allow_html=True,
        )
        with st.form(f"call_update_{selected_id}"):
            current_status = row.status if row.status in STATUS_OPTIONS else "Pending"
            new_status = st.selectbox("Call Outcome / Status", STATUS_OPTIONS,
                                      index=STATUS_OPTIONS.index(current_status))
            remark = st.text_area("Calling Remark / Student Feedback",
                                  value=str(row.latest_remark or ""),
                                  placeholder="Enter the student's feedback or call outcome.")
            save = st.form_submit_button("✅ Save Call Status & Log Activity",
                                         type="primary", use_container_width=True)
            if save:
                clean_remark = remark.strip()
                if new_status != "Pending" and not clean_remark:
                    st.warning("Please enter a short remark before saving this call outcome.")
                else:
                    now = now_ist_str()
                    today = today_ist_str()
                    with db_session() as conn:
                        with conn.cursor() as cur:
                            cur.execute("""
                                UPDATE students SET status=%s,latest_remark=%s,last_called_date=%s,updated_at=%s
                                WHERE id=%s AND assigned_to=%s
                            """, (new_status, clean_remark, today, now, int(selected_id), my_username))
                            cur.execute("""
                                INSERT INTO call_logs(student_id,student_name,faculty_username,faculty_name,
                                status,remark,call_date,timestamp) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
                            """, (
                                int(selected_id), str(row.student_name), my_username,
                                st.session_state.full_name, new_status, clean_remark, today, now
                            ))
                    clear_data_cache()
                    st.success("Call status and activity saved.")
                    st.rerun(scope="fragment")

    if menu == "➕ Add / Edit Students":
        header("➕ Add or Edit Student", "Register a new walk-in student or update a student's details")
        tab_add, tab_edit = st.tabs(["➕ Add New Student", "✏️ Edit My Assigned Students"])
        with tab_add:
            if student_form("faculty_add_student", assigned_to=my_username):
                st.rerun()
            st.caption("Students added by faculty are automatically assigned to your account.")
        with tab_edit:
            df = cached_query(
                "SELECT * FROM students WHERE assigned_to=%s ORDER BY student_name",
                params=(my_username,)
            )
            if df.empty:
                st.info("You do not have assigned students to edit.")
            else:
                choices = {f"#{r.id} — {r.student_name} ({r.phone_number})": r.id
                           for r in df.itertuples()}
                label = st.selectbox("Choose your student", list(choices))
                record = df[df.id == choices[label]].iloc[0].to_dict()
                if student_form("faculty_edit_student", record):
                    st.rerun()

    elif menu == "📞 My Assigned Students & Calls":
        header("📞 My Assigned Students & Calls",
               "Tap a phone number to call, then record the call outcome and remarks")
        render_faculty_calling_workspace()

    elif menu == "🕒 My Daily Call Log":
        header("🕒 My Daily Call Log", "Timestamped history of your calls and remarks")
        logs = cached_query("""
            SELECT timestamp,student_name,status,remark,call_date
            FROM call_logs WHERE faculty_username=%s ORDER BY id DESC
        """, params=(my_username,))
        if logs.empty:
            st.info("You have not logged any calls yet.")
        else:
            selected_date = st.date_input("Filter call date", value=now_ist().date())
            filtered = logs[logs.call_date == selected_date.strftime("%Y-%m-%d")]
            st.dataframe(filtered if not filtered.empty else logs,
                         use_container_width=True, hide_index=True)
            st.download_button("📥 Export My Call Log",
                               logs.to_csv(index=False).encode("utf-8"),
                               f"My_Call_Log_{today_ist_str()}.csv", "text/csv")
