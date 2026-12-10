"""Validate explicit C++ correction recipes against the Summer22 CVMFS payloads."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import awkward as ak
import correctionlib
import numpy as np
import uproot
import yaml

BASE = Path("/cvmfs/cms-griddata.cern.ch/cat/metadata")
CAMPAIGN = "Run3-22CDSep23-Summer22-NanoAODv12/latest"


def run(command, log):
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, timeout=90)
    log.write_text(result.stdout)
    if result.returncode:
        raise RuntimeError(f"{command} failed. See {log}\n{result.stdout[-4500:]}")


def run_recipe(executable, name, overrides=None):
    config = {"fileList": "objects.root", "treeList": "Events", "batch": True, "threads": 1,
              "enableSkim": False, "enableSystematics": True, "dtype": "mc", "era": "22pre",
              "recipe": name, "saveFile": f"{name}.root", "metaFile": f"{name}-metadata.root"}
    config.update(overrides or {})
    settings = Path(f"{name}.yaml")
    settings.write_text(yaml.safe_dump(config))
    run([executable, str(settings)], Path(f"{name}.log"))
    with uproot.open(config["saveFile"]) as root:
        result = root["Events"].arrays(library="ak", how=dict)
    if config.get("payload"):
        with uproot.open(config["metaFile"]) as root:
            provenance = json.loads(str(root["__rdf_job_metadata_v1"]))["provenance"]
        digest = sha256(Path(config["payload"]).read_bytes()).hexdigest()
        if provenance[f"task.tutorial.cms.{name}.sha256"] != digest:
            raise ValueError(f"{name} has the wrong payload SHA-256 in metadata")
    for key, value in result.items():
        if ak.num(value).tolist() != [2, 2, 0]:
            raise ValueError(f"{name} changed object multiplicity in {key}")
        if not np.all(np.isfinite(ak.flatten(value))):
            raise ValueError(f"{name} produced a nonfinite value in {key}")
    return result


def check_vectors(arrays, key, expected):
    actual = ak.to_numpy(arrays[key][0])
    np.testing.assert_allclose(actual, expected, rtol=2e-6)
    print(f"{key}: {actual.tolist()}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("--ak8", action="store_true", help="also check the 2024 AK4/AK8 payloads")
    args = parser.parse_args()
    exe = str(args.executable.resolve())
    generator = Path(__file__).with_name("make_objects.py")
    run([sys.executable, str(generator)], Path("generate-objects.log"))

    photon_sf = BASE / "EGM" / CAMPAIGN / "photon.json.gz"
    payload = correctionlib.CorrectionSet.from_file(str(photon_sf))
    for recipe, name, prefix, wp, coordinates in (
        ("photon-id", "Photon-ID-SF", "photon_id", "wp80", (64., 82.)),
        ("photon-csev", "Photon-CSEV-SF", "photon_csev", "MVA80", (.95, .92)),
        ("photon-pixel-veto", "Photon-PixVeto-SF", "photon_pixel_veto", "MVA80", (.95, .92)),
    ):
        output = run_recipe(exe, recipe, {"payload": str(photon_sf),
                                         "photonWorkingPoint": wp, "photonScEtaColumn": "Photon_eta"})
        for label, shift in (("nominal", "sf"), ("up", "sfup"), ("down", "sfdown")):
            check_vectors(output, f"{prefix}_{label}", [
                payload[name].evaluate("2022Re-recoBCD", shift, wp, eta, coordinate)
                for eta, coordinate in zip((.2, 1.8), coordinates)
            ])

    photon_scale = BASE / "EGM" / CAMPAIGN / "photonSS_EtDependent.json.gz"
    output = run_recipe(exe, "photon-scale", {"dtype": "data", "payload": str(photon_scale),
                                               "photonScEtaColumn": "Photon_eta"})
    evaluator = correctionlib.CorrectionSet.from_file(str(photon_scale))["EGMScale_PhoPTsplit_2022preEE"]
    for label, shift in (("calibrated", "scale"), ("up", "scale_up"), ("down", "scale_down")):
        check_vectors(output, f"photon_pt_{label}", [
            pt * evaluator.evaluate(shift, pt, r9, eta)
            for pt, r9, eta in ((64., .95, .2), (82., .92, 1.8))])

    tau = BASE / "TAU" / CAMPAIGN / "tau.json.gz"
    options = {"payload": str(tau), "tauVSjetWorkingPoint": "Medium", "tauVSeWorkingPoint": "VVLoose"}
    output = run_recipe(exe, "tau-energy", options)
    evaluator = correctionlib.CorrectionSet.from_file(str(tau))["tau_energy_scale"]
    for label, shift in (("calibrated", "nom"), ("up", "up"), ("down", "down")):
        check_vectors(output, f"tau_pt_{label}", [
            pt * evaluator.evaluate(pt, eta, dm, 5, "DeepTau2018v2p5", "Medium", "VVLoose", shift)
            for pt, eta, dm in ((48., .6, 0), (63., -.9, 10))])
    output = run_recipe(exe, "tau-id", {**options, "tauIDSyst": "syst_alleras"})
    unknown = yaml.safe_load(Path("tau-id.yaml").read_text())
    unknown.update(tauIDSyst="syst_allerass", saveFile="tau-id-typo.root",
                   metaFile="tau-id-typo-metadata.root")
    bad_config = Path("tau-id-typo.yaml")
    bad_config.write_text(yaml.safe_dump(unknown))
    result = subprocess.run([exe, str(bad_config)], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, timeout=90)
    Path("tau-id-typo.log").write_text(result.stdout)
    if result.returncode == 0 or "has no explicit category 'syst' key 'syst_allerass_up'" not in result.stdout:
        raise ValueError("An unknown tau ID uncertainty did not fail category preflight")
    evaluator = correctionlib.CorrectionSet.from_file(str(tau))["DeepTau2018v2p5VSjet"]
    for label, shift in (("nominal", "nom"), ("up", "syst_alleras_up"), ("down", "syst_alleras_down")):
        check_vectors(output, f"tau_id_{label}", [
            evaluator.evaluate(pt, dm, 5, "Medium", "VVLoose", shift, "dm")
            for pt, dm in ((48., 0), (63., 10))])

    for name, column in (("electron", "Electron_pt_corr_nominal"),
                         ("muon", "Muon_pt_corr_nominal")):
        output = run_recipe(exe, name)
        first = ak.to_list(output[column])
        repeated = run_recipe(exe, name)
        if first != ak.to_list(repeated[column]):
            raise ValueError(f"{name} stochastic correction did not replay")
        print(f"{name}: nominal, shifts and exact replay verified")

    muon = correctionlib.CorrectionSet.from_file(str(BASE / "MUO" / CAMPAIGN / "muon_Z.json.gz"))
    muon_options = {"muonIDCorrection": "NUM_MediumID_DEN_TrackerMuons",
                    "muonIsoCorrection": "NUM_TightPFIso_DEN_MediumID"}
    for mode, key in (("id", "muonIDCorrection"), ("iso", "muonIsoCorrection")):
        output = run_recipe(exe, f"muon-{mode}", muon_options)
        for variation in ("nominal", "systup", "systdown"):
            check_vectors(output, f"muon_{mode}_sf_{variation}_vec", [
                muon[muon_options[key]].evaluate(eta, pt, variation)
                for eta, pt in ((.3, 42.), (-1.2, 54.))])

    electron = correctionlib.CorrectionSet.from_file(str(BASE / "EGM" / CAMPAIGN / "electron.json.gz"))
    for mode, wp in (("id", "Tight"), ("reco", "Reco20to75")):
        output = run_recipe(exe, f"electron-{mode}", {"electronWorkingPoint": "Tight"})
        for label, shift in (("nominal", "sf"), ("up", "sfup"), ("down", "sfdown")):
            check_vectors(output, f"electron_{mode}_sf_{label}_vec", [
                electron["Electron-ID-SF"].evaluate("2022Re-recoBCD", shift, wp, eta, pt)
                for eta, pt in ((.42, 45.), (-1.71, 51.))])

    if args.ak8:
        ak8 = run_recipe(exe, "ak8", {"era": "2024"})
        if np.allclose(ak.to_numpy(ak8["FatJet_mass_corr_nominal"][0]), [79., 108.]):
            raise ValueError("AK8 four-vector mass stayed at the stored values")
        print("AK8: 2024 JEC/JER mass and variations evaluated")



if __name__ == "__main__":
    main()
