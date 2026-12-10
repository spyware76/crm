import os
import re
import secrets
import io
from datetime import date, datetime

import pandas as pd
import psycopg2
import psycopg2.errors
import streamlit as st

# =============================================================================
# CONFIGURATION
# =============================================================================
st.set_page_config(
    page_title="Student CRM",
    page_icon="🎓",
    layout="wide",
    initial_sidebar_state="collapsed",
)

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
# POSTGRESQL DATABASE WRAPPER
# =============================================================================
class PgCursorWrapper:
    def __init__(self, cur):
        self._cur = cur

    def execute(self, sql, params=()):
        sql = sql.replace("?", "%s")
        self._cur.execute(sql, params)
        return self

    def executemany(self, sql, seq_of_params):
        sql = sql.replace("?", "%s")
        self._cur.executemany(sql, seq_of_params)
        return self

    def fetchone(self):
        return self._cur.fetchone()

    def fetchall(self):
        return self._cur.fetchall()

    @property
    def description(self):
        return self._cur.description


class PgConnectionWrapper:
    def __init__(self, conn):
        self._conn = conn

    def cursor(self):
        return PgCursorWrapper(self._conn.cursor())

    def execute(self, sql, params=()):
        cur = self.cursor()
        cur.execute(sql, params)
        return cur

    def executemany(self, sql, seq_of_params):
        cur = self.cursor()
        cur.executemany(sql, seq_of_params)
        return cur

    def commit(self):
        self._conn.commit()

    def rollback(self):
        self._conn.rollback()

    def close(self):
        self._conn.close()


def get_connection():
    if not DATABASE_URL:
        st.error("DATABASE_URL is not set. Add it to Streamlit Secrets or Environment Variables.")
        st.stop()
    raw_conn = psycopg2.connect(DATABASE_URL)
    return PgConnectionWrapper(raw_conn)


def init_db():
    conn = get_connection()
    try:
        cur = conn.cursor()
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

        # Convert old status values into the current four-status system if migrated.
        cur.execute("""
            UPDATE students SET status = CASE
                WHEN status = 'Admission Confirmed' THEN 'Confirm'
                WHEN status IN ('Follow-Up Required', 'No Response') THEN 'Pending'
                WHEN status NOT IN ('Pending','Interested','Not Interested','Confirm') THEN 'Pending'
                ELSE status END
        """)
        cur.execute("""
            UPDATE call_logs SET status = CASE
                WHEN status = 'Admission Confirmed' THEN 'Confirm'
                WHEN status IN ('Follow-Up Required', 'No Response') THEN 'Pending'
                WHEN status NOT IN ('Pending','Interested','Not Interested','Confirm') THEN 'Pending'
                ELSE status END
        """)
        cur.execute("SELECT COUNT(*) FROM users WHERE LOWER(username)='admin'")
        if cur.fetchone()[0] == 0:
            cur.execute("""
                INSERT INTO users(username,full_name,department,password,role,created_at)
                VALUES(?,?,?,?,?,?)
            """, (
                "admin", "Head of Department", "Commerce & Computer Science",
                "admin", "HOD", datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ))
        conn.commit()
    finally:
        conn.close()


def clean_phone(value):
    value = re.sub(r"[^\d+]", "", str(value or "").strip())
    if value.count("+") > 1:
        value = value.replace("+", "")
    return value


def tel_href(phone):
    return "tel:" + re.sub(r"[^\d+]", "", str(phone or ""))


def create_session(username):
    token = secrets.token_urlsafe(32)
    conn = get_connection()
    try:
        conn.execute(
            "INSERT INTO sessions(token,username,created_at) VALUES(?,?,?)",
            (token, username, datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
        )
        conn.commit()
    finally:
        conn.close()
    return token


def restore_session(token):
    if not token:
        return None
    conn = get_connection()
    try:
        row = conn.execute("""
            SELECT u.username,u.full_name,u.role
            FROM sessions s JOIN users u ON s.username=u.username
            WHERE s.token=? AND u.is_active=1
        """, (token,)).fetchone()
        return row
    finally:
        conn.close()


def logout():
    token = str(st.query_params.get("session", ""))
    conn = get_connection()
    try:
        conn.execute("DELETE FROM sessions WHERE token=?", (token,))
        conn.commit()
    finally:
        conn.close()
    st.query_params.clear()
    for key in ("authenticated", "username", "full_name", "role", "active_student_id"):
        st.session_state[key] = False if key == "authenticated" else ""
    st.rerun()


def load_students(where="", params=()):
    conn = get_connection()
    try:
        sql = (
            "SELECT s.*,u.full_name AS faculty_name FROM students s "
            "LEFT JOIN users u ON s.assigned_to=u.username " + where
        ).replace("?", "%s")
        return pd.read_sql_query(sql, conn._conn, params=params if params else None)
    finally:
        conn.close()


def save_student(student_id, values, assigned_to=None):
    conn = get_connection()
    try:
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if student_id is None:
            conn.execute("""
                INSERT INTO students
                (student_name,phone_number,caste,previous_college,course_interest,
                 assigned_to,status,latest_remark,email,address,updated_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)
            """, (*values[:5], assigned_to, "Pending", "", values[5], values[6], now))
        else:
            conn.execute("""
                UPDATE students SET student_name=?,phone_number=?,caste=?,
                previous_college=?,course_interest=?,email=?,address=?,updated_at=?
                WHERE id=?
            """, (*values[:5], values[5], values[6], now, int(student_id)))
        conn.commit()
    finally:
        conn.close()


def student_form(prefix, existing=None, assigned_to=None):
    """Reusable add/edit form. Returns True after a successful save."""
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
            if len(re.sub(r"\D", "", phone_clean)) < 7:
                st.error("Please enter a valid phone number (at least 7 digits).")
                return False
            values = (
                name.strip(), phone_clean, caste.strip(), college.strip(),
                course, email.strip(), address.strip()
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
    "active_student_id": None,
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
                conn = get_connection()
                try:
                    user = conn.execute("""
                        SELECT username,full_name,role,is_active,password FROM users
                        WHERE LOWER(username)=?
                    """, (username,)).fetchone()
                finally:
                    conn.close()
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
# NAVIGATION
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
            "🎯 Group & Assign Students",
            "👥 Manage Faculty Profiles",
            "🗂️ Master Student Database",
            "📑 Reports & Excel Export",
        ])
    else:
        menu = st.radio("Faculty Workspace", [
            "📞 My Assigned Students & Calls",
            "➕ Add / Edit Students",
            "🕒 My Daily Call Log",
        ])
    st.divider()
    if st.button("🚪 Logout", use_container_width=True):
        logout()

# =============================================================================
# HOD / ADMIN PAGES
# =============================================================================
if st.session_state.role == "HOD":
    conn = get_connection()
    try:
        if menu == "📊 Meeting & Daily Activity Report":
            header("📊 HOD Meeting & Faculty Performance Dashboard",
                   "Student status, daily remarks and faculty-wise activity")
            students = pd.read_sql_query("SELECT * FROM students", conn._conn)
            logs = pd.read_sql_query("SELECT * FROM call_logs", conn._conn)
            faculties = pd.read_sql_query(
                "SELECT username,full_name FROM users WHERE role='Faculty'", conn._conn
            )
            if students.empty:
                st.info("No student records yet. Add students or upload a CSV sheet.")
            else:
                today = date.today().strftime("%Y-%m-%d")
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
                selected_date = f1.date_input("Select Activity Date", value=date.today())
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
            header("📤 Upload Master Student Data", "Import student CSV files with duplicate checks")
            sample = pd.DataFrame({
                "student_name": ["Aarav Sharma", "Sneha Patil"],
                "phone_number": ["9876543210", "9123456780"],
                "caste": ["Open", "OBC"],
                "previous_college": ["ABC Junior College", "XYZ College"],
                "course_interest": ["BCA", "BBA"],
                "email": ["aarav@example.com", "sneha@example.com"],
                "address": ["Dhule", "Dhule"],
            })
            st.download_button("📥 Download Sample CSV Template",
                               sample.to_csv(index=False).encode("utf-8"),
                               "student_master_template.csv", "text/csv")
            uploaded = st.file_uploader("Upload Student CSV", type=["csv"])
            if uploaded:
                try:
                    df = pd.read_csv(uploaded, dtype=str).fillna("")
                    df.columns = [str(c).strip().lower().replace(" ", "_") for c in df.columns]
                    if not {"student_name", "phone_number"}.issubset(df.columns):
                        st.error("CSV must include student_name and phone_number columns.")
                    else:
                        skip_duplicates = st.checkbox("Skip duplicate name + phone records", value=True)
                        st.write(f"Preview: {len(df)} rows")
                        st.dataframe(df.head(10), use_container_width=True, hide_index=True)
                        if st.button("✅ Import Students", type="primary"):
                            existing = set()
                            if skip_duplicates:
                                existing = {
                                    (str(a).strip().lower(), clean_phone(b))
                                    for a, b in conn.execute("SELECT student_name,phone_number FROM students").fetchall()
                                }
                            inserted = skipped = 0
                            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            for _, row in df.iterrows():
                                name = str(row.get("student_name", "")).strip()
                                phone = clean_phone(row.get("phone_number", ""))
                                if not name or len(re.sub(r"\D", "", phone)) < 7:
                                    skipped += 1
                                    continue
                                key = (name.lower(), phone)
                                if skip_duplicates and key in existing:
                                    skipped += 1
                                    continue
                                course = str(row.get("course_interest", "Other")).strip().upper() or "OTHER"
                                course = course if course in COURSE_OPTIONS[:3] else ("Other" if course == "OTHER" else f"Other ({course})")
                                conn.execute("""
                                    INSERT INTO students(student_name,phone_number,caste,previous_college,
                                    course_interest,email,address,status,updated_at)
                                    VALUES(?,?,?,?,?,?,?,'Pending',?)
                                """, (
                                    name, phone, row.get("caste", "Not Specified") or "Not Specified",
                                    row.get("previous_college", "Not Specified") or "Not Specified",
                                    course, row.get("email", ""), row.get("address", ""), now
                                ))
                                existing.add(key)
                                inserted += 1
                            conn.commit()
                            st.success(f"Imported {inserted} students; skipped {skipped} invalid/duplicate rows.")
                except Exception as exc:
                    conn.rollback()
                    st.error(f"CSV import failed: {exc}")

        elif menu == "➕ Add / Edit Students":
            header("➕ Add or Edit Student Information",
                   "Register walk-in/new students or update existing student details")
            tab_add, tab_edit = st.tabs(["➕ Add New Student", "✏️ Edit Existing Student"])
            with tab_add:
                if student_form("admin_student"):
                    st.rerun()
            with tab_edit:
                df = pd.read_sql_query("SELECT * FROM students ORDER BY student_name", conn._conn)
                if df.empty:
                    st.info("No students available to edit.")
                else:
                    options = {f"#{r.id} — {r.student_name} ({r.phone_number})": r.id
                               for r in df.itertuples()}
                    selected_label = st.selectbox("Choose Student", list(options))
                    selected = df[df.id == options[selected_label]].iloc[0].to_dict()
                    if student_form("admin_edit_student", selected):
                        st.rerun()

        elif menu == "🎯 Group & Assign Students":
            header("🎯 Group & Assign Students", "Assign unassigned students to active faculty")
            faculty = pd.read_sql_query(
                "SELECT username,full_name FROM users WHERE role='Faculty' AND is_active=1", conn._conn
            )
            unassigned = pd.read_sql_query(
                "SELECT * FROM students WHERE assigned_to IS NULL OR TRIM(assigned_to)=''", conn._conn
            )
            if faculty.empty:
                st.warning("Create an active Faculty profile first.")
            elif unassigned.empty:
                st.success("All students have been assigned.")
            else:
                st.metric("Unassigned Students", len(unassigned))
                tab_group, tab_auto = st.tabs(["Filter and Assign", "Distribute Equally"])
                with tab_group:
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
                    st.dataframe(view[["id", "student_name", "phone_number", "course_interest", "caste"]],
                                 use_container_width=True, hide_index=True)
                    faculty_map = {f"{r.full_name} ({r.username})": r.username for r in faculty.itertuples()}
                    if not view.empty:
                        target = st.selectbox("Assign to Faculty", list(faculty_map))
                        limit = st.number_input("Number of students", 1, len(view), len(view))
                        if st.button("✅ Assign Selected Group", type="primary"):
                            ids = view.id.head(int(limit)).tolist()
                            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            conn.executemany("UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                             [(faculty_map[target], now, int(i)) for i in ids])
                            conn.commit()
                            st.success(f"Assigned {len(ids)} students.")
                            st.rerun()
                with tab_auto:
                    labels = {r.username: f"{r.full_name} ({r.username})" for r in faculty.itertuples()}
                    selected_faculties = st.multiselect(
                        "Select faculty for round-robin distribution",
                        faculty.username.tolist(), default=faculty.username.tolist(),
                        format_func=lambda x: labels.get(x, x),
                    )
                    if st.button("⚡ Distribute Equally", type="primary"):
                        if not selected_faculties:
                            st.error("Select at least one faculty.")
                        else:
                            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            ids = unassigned.id.tolist()
                            conn.executemany(
                                "UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                [(selected_faculties[i % len(selected_faculties)], now, int(sid))
                                 for i, sid in enumerate(ids)],
                            )
                            conn.commit()
                            st.success(f"Distributed {len(ids)} students across {len(selected_faculties)} faculty members.")
                            st.rerun()

        elif menu == "👥 Manage Faculty Profiles":
            header("👥 Manage Faculty Profiles", "Create staff accounts, reset passwords and manage access")
            left, right = st.columns([1, 1.4])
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
                        else:
                            try:
                                conn.execute("""
                                    INSERT INTO users(username,full_name,department,password,role,created_at)
                                    VALUES(?,?,?,?, 'Faculty',?)
                                """, (username, full_name.strip(), department.strip(), password,
                                      datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                                conn.commit()
                                st.success("Faculty account created.")
                                st.rerun()
                            except psycopg2.errors.UniqueViolation:
                                conn.rollback()
                                st.error("That username already exists.")
                st.divider()
                st.subheader("🔑 Reset Password")
                users = pd.read_sql_query("SELECT username,full_name,role FROM users", conn._conn)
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
                                conn.execute("UPDATE users SET password=? WHERE username=?",
                                             (new_password, user_map[target_user]))
                                conn.commit()
                                st.success("Password updated.")
            with right:
                st.subheader("📋 Staff Accounts")
                staff = pd.read_sql_query(
                    "SELECT id,username,full_name,department,role,is_active,created_at FROM users", conn._conn
                )
                st.dataframe(staff, use_container_width=True, hide_index=True)
                faculty_only = staff[staff.role == "Faculty"]
                if not faculty_only.empty:
                    toggle_map = {
                        f"{r.full_name} ({r.username}) — {'Active' if r.is_active else 'Inactive'}":
                        (r.username, int(r.is_active)) for r in faculty_only.itertuples()
                    }
                    choice = st.selectbox("Activate / Deactivate Faculty", list(toggle_map))
                    target, active = toggle_map[choice]
                    if st.button("Deactivate Account" if active else "Activate Account"):
                        conn.execute("UPDATE users SET is_active=? WHERE username=?",
                                     (0 if active else 1, target))
                        conn.commit()
                        st.success("Faculty account status updated.")
                        st.rerun()

        elif menu == "🗂️ Master Student Database":
            header("🗂️ Master Student Database", "Search, filter, edit and export the complete student list")
            df = pd.read_sql_query("""
                SELECT s.*,u.full_name AS faculty_name
                FROM students s LEFT JOIN users u ON s.assigned_to=u.username
                ORDER BY s.id DESC
            """, conn._conn)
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
                st.download_button("📥 Export Current View to CSV",
                                   view.to_csv(index=False).encode("utf-8"),
                                   f"student_database_{date.today()}.csv", "text/csv")
                st.dataframe(view, use_container_width=True, hide_index=True)
                st.subheader("✏️ Edit Student")
                if not view.empty:
                    edit_options = {f"#{r.id} — {r.student_name} ({r.phone_number})": r.id
                                    for r in view.itertuples()}
                    selected_label = st.selectbox("Select a student to edit", list(edit_options))
                    selected_row = df[df.id == edit_options[selected_label]].iloc[0].to_dict()
                    with st.expander("Open student editor"):
                        if student_form("master_edit_student", selected_row):
                            st.rerun()
                st.subheader("🔁 Reassign Students")
                active_faculty = pd.read_sql_query(
                    "SELECT username,full_name FROM users WHERE role='Faculty' AND is_active=1", conn._conn
                )
                reassignment = {"Unassign": None}
                for r in active_faculty.itertuples():
                    reassignment[f"{r.full_name} ({r.username})"] = r.username
                target_label = st.selectbox("New assignment for filtered students", list(reassignment))
                if st.button("Apply Reassignment"):
                    if view.empty:
                        st.warning("No filtered students to reassign.")
                    else:
                        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        conn.executemany("UPDATE students SET assigned_to=?,updated_at=? WHERE id=?",
                                         [(reassignment[target_label], now, int(i)) for i in view.id])
                        conn.commit()
                        st.success(f"Updated {len(view)} student assignments.")
                        st.rerun()

        elif menu == "📑 Reports & Excel Export":
            header("📑 Reports & Excel Export",
                   "Create printable filtered reports and download multi-sheet Excel workbooks")
            students = pd.read_sql_query("""
                SELECT s.id,s.student_name,s.phone_number,s.email,s.address,s.caste,
                       s.previous_college,s.course_interest,s.status,s.assigned_to,
                       u.full_name AS faculty_name,s.latest_remark,s.last_called_date,s.updated_at
                FROM students s LEFT JOIN users u ON s.assigned_to=u.username
            """, conn._conn)
            logs = pd.read_sql_query("SELECT * FROM call_logs ORDER BY id DESC", conn._conn)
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
                    f"CRM_Report_{date.today()}.xlsx",
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    type="primary",
                    use_container_width=True,
                )
                st.download_button(
                    "📄 Download Filtered Student List (CSV)",
                    filtered.to_csv(index=False).encode("utf-8"),
                    f"Filtered_Students_{date.today()}.csv", "text/csv",
                )
                st.caption("The Excel workbook contains filtered student details, status totals, course totals, faculty-wise status, course-versus-status and related call activity. Use your browser's Print command to print the report preview.")
    finally:
        conn.close()

# =============================================================================
# FACULTY PAGES
# =============================================================================
elif st.session_state.role == "Faculty":
    my_username = st.session_state.username
    conn = get_connection()
    try:
        if menu == "➕ Add / Edit Students":
            header("➕ Add or Edit Student", "Register a new walk-in student or update a student's details")
            tab_add, tab_edit = st.tabs(["➕ Add New Student", "✏️ Edit My Assigned Students"])
            with tab_add:
                if student_form("faculty_add_student", assigned_to=my_username):
                    st.rerun()
                st.caption("Students added by faculty are automatically assigned to your account.")
            with tab_edit:
                df = pd.read_sql_query(
                    "SELECT * FROM students WHERE assigned_to=%s ORDER BY student_name",
                    conn._conn, params=(my_username,)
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
            df = pd.read_sql_query(
                "SELECT * FROM students WHERE assigned_to=%s ORDER BY id ASC",
                conn._conn, params=(my_username,)
            )
            if df.empty:
                st.info("No students assigned yet. You can add a new student from the Add / Edit Students page.")
            else:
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
                            st.rerun()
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
                            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            today = date.today().strftime("%Y-%m-%d")
                            conn.execute("""
                                UPDATE students SET status=?,latest_remark=?,last_called_date=?,updated_at=?
                                WHERE id=? AND assigned_to=?
                            """, (new_status, clean_remark, today, now, int(selected_id), my_username))
                            conn.execute("""
                                INSERT INTO call_logs(student_id,student_name,faculty_username,faculty_name,
                                status,remark,call_date,timestamp) VALUES(?,?,?,?,?,?,?,?)
                            """, (
                                int(selected_id), str(row.student_name), my_username,
                                st.session_state.full_name, new_status, clean_remark, today, now
                            ))
                            conn.commit()
                            st.success("Call status and activity saved.")
                            st.rerun()

        elif menu == "🕒 My Daily Call Log":
            header("🕒 My Daily Call Log", "Timestamped history of your calls and remarks")
            logs = pd.read_sql_query("""
                SELECT timestamp,student_name,status,remark,call_date
                FROM call_logs WHERE faculty_username=%s ORDER BY id DESC
            """, conn._conn, params=(my_username,))
            if logs.empty:
                st.info("You have not logged any calls yet.")
            else:
                selected_date = st.date_input("Filter call date", value=date.today())
                filtered = logs[logs.call_date == selected_date.strftime("%Y-%m-%d")]
                st.dataframe(filtered if not filtered.empty else logs,
                             use_container_width=True, hide_index=True)
                st.download_button("📥 Export My Call Log",
                                   logs.to_csv(index=False).encode("utf-8"),
                                   f"My_Call_Log_{date.today()}.csv", "text/csv")
    finally:
        conn.close()
