import os
import csv
import re
import hashlib

ROOT = "/home/neimog/Nextcloud/MusicData/Samples/Orchidea"
if not os.path.exists(ROOT):
    ROOT = input("Give me the complet path to Orchidea Folder: ")

OUTPUT = "src/l.orchidea.csv"

FAMILY_FULL = {
    "Brass": "Brass",
    "Strings": "Strings",
    "PluckedStrings": "Plucked Strings",
    "Percussion": "Percussion",
    "Winds": "Winds",
    "Keyboards": "Keyboards",
}

DYNAMICS_ID = {
    "pp": 0,
    "p": 1,
    "mp": 2,
    "mf": 2,
    "f": 3,
    "ff": 4,
}

NOTE_TO_SEMITONE = {
    "C": 0, "C#": 1,
    "D": 2, "D#": 3,
    "E": 4,
    "F": 5, "F#": 6,
    "G": 7, "G#": 8,
    "A": 9, "A#": 10,
    "B": 11
}

def pitch_to_midi(pitch):
    m = re.match(r"^([A-G]#?)(-?\d+)$", pitch)
    if not m:
        return ""
    note, octave = m.groups()
    return 12 * (int(octave) + 1) + NOTE_TO_SEMITONE[note]

def detect_pitch(token):
    return re.match(r"^[A-G]#?-?\d+$", token)

def detect_retune(token):
    return re.match(r"^T\d+[ud]$", token)

def stable_fold(value):
    h = hashlib.md5(value.encode()).hexdigest()
    return int(h, 16) % 5

rows = []

for root, _, files in os.walk(ROOT):
    for file in files:
        if not file.endswith(".wav"):
            continue

        full_path = os.path.join(root, file)
        rel_path = os.path.relpath(full_path, ROOT)
        parts = rel_path.split(os.sep)

        if len(parts) < 3:
            continue

        family = parts[0]
        family_full = FAMILY_FULL.get(family, family)

        instrument_folder = parts[1]
        technique_folder = parts[2]

        # -------- Mute from folder --------
        mute_abbr = "N"
        mute_full = "None"
        base_instr = instrument_folder

        if "+" in instrument_folder:
            base_instr, mute_part = instrument_folder.split("+", 1)
            mute_tokens = mute_part.split("_")
            mute_abbr = "".join([t[0].upper() for t in mute_tokens])
            mute_full = mute_tokens[-1].capitalize()

        instrument_abbr = base_instr.replace("_", "")
        instrument_full = base_instr.replace("_", " ")

        name = file.replace(".wav", "")
        tokens = name.split("-")

        if len(tokens) < 2:
            continue

        # -------- FIXED --------
        technique_abbr = tokens[1]  # always second token

        pitch = ""
        pitch_id = ""
        dynamics = ""
        dynamics_id = ""
        instance_id = 0
        retune = False

        for token in tokens:

            if token in DYNAMICS_ID:
                dynamics = token
                dynamics_id = DYNAMICS_ID[token]

            elif detect_pitch(token):
                pitch = token
                pitch_id = pitch_to_midi(token)

            elif detect_retune(token):
                retune = True

        fold = stable_fold(rel_path)

        rows.append([
            rel_path,
            family,
            family_full,
            instrument_abbr,
            instrument_full,
            technique_abbr,
            technique_folder,
            pitch,
            pitch_id,
            dynamics,
            dynamics_id,
            instance_id,
            mute_abbr,
            mute_full,
            "",
            retune,
            fold
        ])

with open(OUTPUT, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "Path",
        "Family (abbr.)",
        "Family (in full)",
        "Instrument (abbr.)",
        "Instrument (in full)",
        "Technique (abbr.)",
        "Technique (in full)",
        "Pitch",
        "Pitch ID (if applicable)",
        "Dynamics",
        "Dynamics ID (if applicable)",
        "Instance ID",
        "Mute (abbr.)",
        "Mute (in full)",
        "String ID (if applicable)",
        "Needed digital retuning",
        "Fold"
    ])
    writer.writerows(rows)

print("CSV written to", OUTPUT)

