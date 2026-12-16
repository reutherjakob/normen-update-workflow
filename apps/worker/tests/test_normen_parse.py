from worker.workflows.normen_update import parse_norm_entries


def test_parse_extracts_norm_and_date():
    files = [
        {"name": "OENORM_B_2110_2013_03_15_Allgemeine Vertragsbestimmungen.pdf", "path": "/LIMET-Normen/01_ÖNORMEN/OENORM_B_2110_2013_03_15.pdf"},
        {"name": "OENORM_H_6020_2024_03_01_Lüftung.pdf", "path": "/LIMET-Normen/01_ÖNORMEN/OENORM_H_6020_2024_03_01.pdf"},
    ]
    entries = parse_norm_entries(files)
    assert len(entries) == 2
    assert entries[0].stored_date == "2013-03-15"
    assert "B 2110" in entries[0].norm_id
    assert entries[1].stored_date == "2024-03-01"


def test_parse_skips_old_versions_and_non_pdf():
    files = [
        {"name": "OENORM_S_5214-1_2002-01-01_ZURÜCKGEZOGEN.pdf", "path": "/LIMET-Normen/01_ÖNORMEN/alte Versionen/x.pdf"},
        {"name": "Thumbs.db", "path": "/LIMET-Normen/01_ÖNORMEN/Thumbs.db"},
        {"name": "Normenübersicht.xlsx", "path": "/LIMET-Normen/00/Normenübersicht.xlsx"},
        {"name": "OENORM_S_5212_2026_09_01_de.pdf", "path": "/LIMET-Normen/01_ÖNORMEN/OENORM_S_5212_2026_09_01_de.pdf"},
    ]
    entries = parse_norm_entries(files)
    assert len(entries) == 1
    assert entries[0].stored_date == "2026-09-01"


def test_parse_deduplicates():
    files = [
        {"name": "OENORM_EN_1717_2023_07_01_de.pdf", "path": "/LIMET-Normen/01_ÖNORMEN/a.pdf"},
        {"name": "OENORM_EN_1717_2023_07_01_de_Schutz.pdf", "path": "/LIMET-Normen/01_ÖNORMEN/b.pdf"},
    ]
    entries = parse_norm_entries(files)
    assert len(entries) == 1
