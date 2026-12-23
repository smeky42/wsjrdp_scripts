# wsjrdp Skripte

Siehe auch [CONTRIBUTING.md](./CONTRIBUTING.md) mit Hinweisen zum Ausführen.

## Umgebungs-Variablen

* `WSJRDP_SCRIPTS_CONFIG` - Die Konfigurations-Datei, die geladen werden soll (Default `config-dev.yml`).
  Siehe [Konfigurations-Dateien](#konfigurations-dateien).
* `WSJRDP_SCRIPTS_START_TIME` - Start-Zeit, wird nur außerhalb von Produktion verwendet (kein Default).

## Konfigurations-Dateien

Empfehlung: Eigene Konfigurations-Dateien in `~/.config/wsjrdp_scripts/`
anlegen. Dort liegen Zugangsdaten außerhalb des Repositorys und gelten
für alle Checkouts und Worktrees.

* `config-prod.yml` - Zugangsdaten für Produktion.
* `config-dev.local.yml` - Eigene Werte für die Entwicklung. Sie
  überschreiben einzelne Werte aus `config-dev.yml`; nur die
  abweichenden Schlüssel eintragen.

```sh
mkdir -p ~/.config/wsjrdp_scripts
chmod 700 ~/.config/wsjrdp_scripts
```

Ein reiner Dateiname wird in dieser Reihenfolge gesucht, die erste
gefundene Datei gilt:

1. aktuelles Verzeichnis
2. `.wsjrdp_scripts_local_config/`
3. `~/.config/wsjrdp_scripts/`

Die zugehörige `*.local.yml`-Datei wird unabhängig davon genauso
gesucht. Ein Pfad mit Verzeichnis (auch `./config-test.yml`) wird genau
so verwendet, ohne weitere Suche.

## Tools

### Datenbank Dump

Einen dump der konfigurierten Datenbank in eine Datei schreiben. Wenn
`<dump_path>` nicht angegeben ist, dann wird in
`data/<db-name>.<timestamp>.dump` geschrieben.

```sh
uv run tools/db_dump.py [--format=[p,c,t,d]] [dump_path]
WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run tools/db_dump.py [--format=[p,c,t,d]] [dump_path]
```

### Datenbank Restore

Einen Datenbank-dump wieder einstellen. Aktuell ist es nicht möglich,
einen Datenbank-dump in Produktion einzuspielen!

```sh
uv run tools/db_restore.py [dump_path]
```

### Produktions-Datenbank in Development-Umgebung einspielen

Hinweis: Für den restore wird `config-dev.yml` gelesen.

```sh
WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run tools/db_dump_and_restore_into_dev.py
```


## Beispiel-Skripte

Beispiel Skripte finden sich im Unterverzeichnis
[`examples`](./examples/). Um z.B. eine Test-E-Mail zu schicken, kann
man

```sh
uv run examples/example_send_plaintext_email.py
```

aufrufen.


## Zugriff auf Hitobito Test (hit) Umgebung

Siehe auch https://github.com/hitobito/development/blob/master/docker-compose.yml


### PostgreSQL

* Host: `localhost`
* Port: `5432`
* User: `hitobito`
* Password: `hitobito`
* Database: `hitobito_development`


### Mailcatcher

* Host: `localhost`
* WebUI: [`http://localhost:1080`](http://localhost:1080)
* SMTP-Server: `1025`
* SMTP-Port: `1025`


### Hitobito

* URL: [`http://localhost:3000`](http://localhost:3000)


### Send Mail
```bash
# Test mit hitobito dev auf http://localhost:1080/
uv run tools/mailing_from_yml.py tools/$DATUM__$NAME.yml

# Produktiv mit Mailserver
WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run tools/mailing_from_yml.py tools/$DATUM__$NAME.yml
```
