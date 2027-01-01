"""Idempotent Superset user & RBAC hardening (Ticket B11 Lot P0).

- Rotates `admin` password to `SUPERSET_ADMIN_PASSWORD` from environment.
- Creates/updates a non-admin read-only `viewer` account (`Gamma` + `Gold_Viewer_RO`)
  granted read-only access to the Gold dashboards & serving database, with ZERO
  write/admin/SQL Lab DML rights.
- Never prints passwords.
"""

from __future__ import annotations

import json
import os
import sys

from superset.app import create_app


def main() -> int:
    admin_pw = os.environ.get("SUPERSET_ADMIN_PASSWORD", "").strip()
    viewer_user = os.environ.get("SUPERSET_VIEWER_USER", "viewer").strip()
    viewer_pw = os.environ.get("SUPERSET_VIEWER_PASSWORD", "").strip()

    if not admin_pw or admin_pw == "admin" or len(admin_pw) < 16:
        raise ValueError("SUPERSET_ADMIN_PASSWORD must be strong (>= 16 chars, not 'admin').")
    if not viewer_pw or viewer_pw == "admin" or len(viewer_pw) < 16:
        raise ValueError("SUPERSET_VIEWER_PASSWORD must be strong (>= 16 chars, not 'admin').")

    app = create_app()
    with app.app_context():
        from superset import db, security_manager

        # 1. Reset admin password
        admin = security_manager.find_user(username="admin")
        if admin is None:
            admin_role = security_manager.find_role("Admin")
            admin = security_manager.add_user(
                "admin", "Admin", "User", "admin@local.dev", admin_role, admin_pw
            )
        else:
            security_manager.reset_password(admin.id, admin_pw)

        # 2. Ensure least-privilege read-only role for Gold dashboards
        ro_role = security_manager.find_role("Gold_Viewer_RO")
        if ro_role is None:
            ro_role = security_manager.add_role("Gold_Viewer_RO")

        gamma_role = security_manager.find_role("Gamma")
        db_perm = security_manager.find_permission_view_menu(
            "database_access", "[Panier Abandon Gold (Read-Only)].(id:1)"
        )
        if db_perm is not None and db_perm not in ro_role.permissions:
            ro_role.permissions.append(db_perm)
        for ds_name in (
            "[Panier Abandon Gold (Read-Only)].[gold_funnel_cube](id:1)",
            "[Panier Abandon Gold (Read-Only)].[gold_session_features](id:2)",
            "[Panier Abandon Gold (Read-Only)].[gold_kpi_hourly](id:3)",
            "[Panier Abandon Gold (Read-Only)].[gold_ml_model_metrics](id:4)",
        ):
            pvm = security_manager.find_permission_view_menu("datasource_access", ds_name)
            if pvm is not None and pvm not in ro_role.permissions:
                ro_role.permissions.append(pvm)
        db.session.commit()

        # 3. Create or update viewer user (Gamma + Gold_Viewer_RO, NOT Admin!)
        viewer = security_manager.find_user(username=viewer_user)
        if viewer is None:
            viewer = security_manager.add_user(
                viewer_user,
                "Viewer",
                "ReadOnly",
                "viewer@local.dev",
                [r for r in (gamma_role, ro_role) if r is not None],
                viewer_pw,
            )
        else:
            viewer.roles = [r for r in (gamma_role, ro_role) if r is not None]
            security_manager.reset_password(viewer.id, viewer_pw)
            db.session.commit()

        users_summary = [
            {"username": u.username, "active": bool(u.active), "roles": [r.name for r in u.roles]}
            for u in security_manager.get_all_users()
        ]
        print(json.dumps({"status": "OK", "users": users_summary}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
