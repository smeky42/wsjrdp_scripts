#!/usr/bin/env -S uv run
from __future__ import annotations

import pprint

import wsjrdp2027


_LOGGER = __import__("logging").getLogger(__name__)

_EMAIL2KC = {
    "ulrich.iksinski@units.worldscoutjamboree.de": {
        "attributes": {"mossEmail": ["wsj27-484@worldscoutjamboree.de"]},
        "createdTimestamp": 1769614956482,
        "disableableCredentialTypes": [],
        "email": "ulrich.iksinski@units.worldscoutjamboree.de",
        "emailVerified": True,
        "enabled": True,
        "firstName": "Ulrich",
        "id": "ee983b1f-4fb2-4c4b-befa-ec2994b68f36",
        "lastName": "Iksinski",
        "notBefore": 0,
        "requiredActions": [],
        "totp": False,
        "username": "ulrich.iksinski@units.worldscoutjamboree.de",
    },
}
_USERNAME2KC = {user["username"]: user for user in _EMAIL2KC.values()}


_EXT_EHOC_USERNAMES = []


def main():
    ctx = wsjrdp2027.WsjRdpContext(
        parse_arguments=False,
        __file__=__file__,
        # dry_run=True,
    )
    out_base = ctx.make_out_path("sync_cmt_keycloak__{{ filename_suffix }}")
    log_filename = out_base.with_suffix(".log")
    ctx.configure_log_file(log_filename)

    email2keycloak_user = {}
    username2keycloak_user = {}

    # for group_name in ["CMT"]:
    # for group_name in ["CMT", "BMT", "IST", "UL"]:
    for group_name in ["UL"]:
        keycloak_users_cmt = wsjrdp2027.keycloak.get_users_in_group(ctx, group_name)
        keycloak_users_cmt = [user for user in keycloak_users_cmt if user["enabled"]]

        # for i, user in enumerate(keycloak_users_cmt):
        #     print()
        #     username = user['username']
        #     print(i, username)
        #     user_old = _USERNAME2KC[user['username']]
        #     ctx.keycloak.update_user(username, user_old)#, dry_run=True)
        #
        # raise SystemExit(42)

        missing_emails = []
        for user in keycloak_users_cmt:
            if "email" not in user:
                print()
                print("Missing email!")
                print(user)
                missing_emails.append(user["username"])

        print(len(missing_emails), "with missing email")

        email2keycloak_user.update(
            {user["email"]: user for user in keycloak_users_cmt if user["enabled"]}
        )
        username2keycloak_user.update(
            {user["username"]: user for user in keycloak_users_cmt if user["enabled"]}
        )
        _LOGGER.info(
            f"Found {len(keycloak_users_cmt)} enabled {group_name} users in Keycloak"
        )
    _LOGGER.debug(f"email2keycloak_user = {pprint.pformat(email2keycloak_user)}")

    errors = []

    email2row = {}

    wsjrdp_email_values = []
    moss_email_values = []

    ctx.require_approval_to_run_in_prod()

    with ctx.psycopg_connect() as conn:
        df = wsjrdp2027.load_people_dataframe(
            conn,
            where=wsjrdp2027.PeopleWhere(
                role="UL", exclude_deregistered=True, exclude_primary_group_id=[5, 6, 7]
            ),
            # where=wsjrdp2027.PeopleWhere(primary_group_id=1, exclude_deregistered=True),
            # where=wsjrdp2027.PeopleWhere(id=[21, 65, 413], exclude_deregistered=True),
            log_resulting_data_frame=False,
        )
        _LOGGER.info(f"Found {len(df)} not-deregistered contingent members in Hitobito")

        for p in wsjrdp2027.iter_people_dataframe(df):
            email2row[p.wsjrdp_email] = p

            if not (keycloak_user := email2keycloak_user.get(p.wsjrdp_email)):
                if p["id"] == 1871:
                    _LOGGER.debug(
                        f"{p.role_id_name}: Ignore missing keycloak user (Till Sanders)"
                    )
                else:
                    errors.append(f"{p.role_id_name}: Could not find Keycloak user")
                continue
            keycloak_moss_email = keycloak_user.get("attributes", {}).get(
                "mossEmail", [None]
            )[0]
            if p.moss_email is None:
                errors.append(f"{p.role_id_name}: Missing moss_email")
                continue
            elif keycloak_moss_email is None:
                _LOGGER.info(
                    f"{p.role_id_name}: Missing mossEmail, will set to {p.moss_email}"
                )
                ctx.keycloak().update_user(
                    keycloak_user["username"],
                    {"attributes": {"mossEmail": [p.moss_email]}},
                )
            elif keycloak_moss_email != p.moss_email:
                if keycloak_moss_email.lower() == p.moss_email:
                    _LOGGER.info(
                        f"{p.role_id_name}: Fix mossEmail {keycloak_moss_email!r} -> {p.moss_email!r}"
                    )
                    ctx.keycloak().update_user(
                        keycloak_user["username"],
                        {"attributes": {"mossEmail": [p.moss_email]}},
                    )
                else:
                    errors.append(
                        f"{p.role_id_name}: Unexpected mossEmail={keycloak_moss_email!r}"
                    )
                    continue
            if "wsjrdp_email" not in p.additional_info or p["id"]:
                wsjrdp_email_values.append(
                    {"id": p["id"], "wsjrdp_email": p.wsjrdp_email}
                )
            if "moss_email" not in p.additional_info or p["id"]:
                moss_email_values.append({"id": p["id"], "moss_email": p.moss_email})

        if errors:
            for err in errors:
                _LOGGER.error(err)
            return 1
        return 23

        # if wsjrdp_email_values:
        #     _LOGGER.info(f"Update wsjrdp_email for {len(wsjrdp_email_values)} people")
        #     wsjrdp2027.pg.pg_update_people_additional_info_email(
        #         conn, "wsjrdp_email", wsjrdp_email_values, now=ctx.start_time
        #     )
        # else:
        #     _LOGGER.info("No need to update wsjrdp_email for synced people")
        #
        # if moss_email_values:
        #     _LOGGER.info(f"Update moss_email for {len(moss_email_values)} people")
        #     wsjrdp2027.pg.pg_update_people_additional_info_email(
        #         conn, "moss_email", moss_email_values, now=ctx.start_time
        #     )
        # else:
        #     _LOGGER.info("No need to update moss_email for synced people")

    # Update keycloak users

    for email, user in email2keycloak_user.items():
        keycloak_moss_email = user.get("attributes", {}).get("mossEmail", [None])[0]
        assert email == user["email"]
        if email not in email2row:
            if user["username"] in ("umanagement", "bpowell"):
                _LOGGER.info(
                    f"{email}: Ignore, not expected to have associated Hitobito account"
                )
            elif user["username"] in ["aothmer", "lriesner", "mdenzer", "vvorholz"]:
                if keycloak_moss_email == email:
                    _LOGGER.info(
                        f"{email}: No Hitobito account yet, mossEmail == email == {email}"
                    )
                elif keycloak_moss_email is None:
                    _LOGGER.info(
                        f"{email}: No Hitobito account yet, set mossEmail to {email}"
                    )
                    wsjrdp2027.keycloak.update_user(
                        ctx,
                        user["username"],
                        {"attributes": {"mossEmail": [user["email"]]}},
                    )
                else:
                    errors.append(
                        f"Unexpected mossEmail == {keycloak_moss_email!r} where email = {email!r}"
                    )
            else:
                errors.append(
                    f"No Hitobito user for Keycloak user {user['username']}, email={user['email']}"
                )

    if errors:
        for err in errors:
            _LOGGER.error(err)
        return 1

    _LOGGER.info("")
    _LOGGER.info(
        f"Moss E-Mail Adresses for eHOC+ ({len(_EXT_EHOC_USERNAMES)} members in list)"
    )
    for username in _EXT_EHOC_USERNAMES:
        user = username2keycloak_user[username]
        print(user["email"])
    print()

    _LOGGER.info("")
    _LOGGER.info("Output directory: %s", ctx.out_dir)
    _LOGGER.info("  Log file: %s", log_filename)


if __name__ == "__main__":
    __import__("sys").exit(main())
