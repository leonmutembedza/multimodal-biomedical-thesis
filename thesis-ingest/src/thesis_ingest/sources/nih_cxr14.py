import csv
import logging
import tarfile
from pathlib import Path

from thesis_ingest.core.download import download
from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.base import IngestContext, Source
from thesis_ingest.sources.util import read_png_header

LABEL_URL = "https://nihcc.app.box.com/index.php?rm=box_download_shared_file&vanity_name=ChestXray-NIHCC&file_id=f_219760887468"
ARCHIVE_URL = "https://nihcc.box.com/shared/static/"
ARCHIVES = {
    1: ("vfk49d74nhbxq3nqjg0900w5nvkorp5c.gz", "fe8ed0a6961412fddcbb3603c11b3698"),
    2: ("i28rlmbvmfjbl8p2n3ril0pptcmcu9d1.gz", "ab07a2d7cbe6f65ddd97b4ed7bde10bf"),
    3: ("f1t00wrtdk94satdfb9olcolqx20z2jp.gz", "2301d03bde4c246388bad3876965d574"),
    4: ("0aowwzs5lhjrceb3qp67ahp0rd1l1etg.gz", "9f1b7f5aae01b13f4bc8e2c44a4b8ef6"),
    5: ("v5e3goj22zr6h8tzualxfsqlqaygfbsn.gz", "1861f3cd0ef7734df8104f2b0309023b"),
    6: ("asi7ikud9jwnkrnkj99jnpfkjdes7l6l.gz", "456b53a8b351afd92a35bc41444c58c8"),
    7: ("jn1b4mw4n6lnh74ovmcjb8y48h8xj07n.gz", "1075121ea20a137b87f290d6a4a5965e"),
    8: ("tvpxmn7qyrgl0w8wfh9kqfjskv6nmm1j.gz", "b61f34cec3aa69f295fbb593cbd9d443"),
    9: ("upyy3ml7qdumlgk2rfcvlb9k6gvqq2pj.gz", "442a3caa61ae9b64e61c561294d1e183"),
    10: ("l6nilvfa9cg3s28tqv1qc1olm3gnz54p.gz", "09ec81c4c31e32858ad8cf965c494b74"),
    11: ("hhq8fkdgvcari67vfhs7ppg2w6ni4jze.gz", "499aefc67207a5a97692424cf5dbeed5"),
    12: ("ioq wiy20ihqwyr8pf4c24eazhh281pbu.gz".replace(" ", ""), "dc9fda1757c2de0032b63347a7d2895c"),
}
logger = logging.getLogger(__name__)
NIH_FINDINGS = (
    "Atelectasis", "Cardiomegaly", "Effusion", "Infiltration", "Mass", "Nodule",
    "Pneumonia", "Pneumothorax", "Consolidation", "Edema", "Emphysema", "Fibrosis",
    "Pleural_Thickening", "Hernia", "No Finding",
)


class NIHCXR14Source(Source):
    info = DatasetInfo("nih_cxr14", "NIH ChestX-ray14", "image", "https://nihcc.app.box.com/v/ChestXray-NIHCC", "2017", "No restrictions; attribution to NIH Clinical Center required", citation="Wang et al., ChestX-ray8, CVPR 2017", notes="Box archives; no GCS")

    def prepare(self, ctx: IngestContext):
        root = ctx.storage.dataset_dir("nih_cxr14"); root.mkdir(parents=True, exist_ok=True)
        meta_uri = ctx.storage.uri("nih_cxr14", "Data_Entry_2017_v2020.csv")
        meta = ctx.storage.path(meta_uri)
        if not meta.is_file():
            meta = ctx.storage.ensure(meta_uri)
            response = ctx.client.get(LABEL_URL); response.raise_for_status(); meta.write_bytes(response.content)
        if "Image Index" not in meta.open(encoding="utf-8-sig", errors="replace").readline():
            meta.unlink(missing_ok=True); raise RuntimeError("NIH labels are invalid; manually place Data_Entry_2017_v2020.csv in bronze/nih_cxr14")
        archives, images = root / "_archives", root / "images"; archives.mkdir(exist_ok=True); images.mkdir(exist_ok=True)
        for number in range(1, min(ctx.settings.nih_archives, 12) + 1):
            marker_rel = f"_archives/images_{number:02d}.extracted"
            marker = ctx.storage.path(ctx.storage.uri("nih_cxr14", marker_rel))
            if marker.is_file(): continue
            name, expected = ARCHIVES[number]
            archive_rel = f"_archives/images_{number:02d}.tar.gz"
            archive_uri = ctx.storage.uri("nih_cxr14", archive_rel)
            archive = ctx.storage.path(archive_uri)
            if not archive.is_file():
                download(ctx.client, ctx.storage, "nih_cxr14", FilePlan(archive_rel, ARCHIVE_URL + name, md5=expected, role="archive"))
                archive = ctx.storage.resolve(archive_uri)
            count = 0
            with tarfile.open(archive, "r:gz") as tar:
                for member in tar:
                    if member.isfile() and member.name.lower().endswith(".png"):
                        image_rel = f"images/{Path(member.name).name}"
                        image_uri = ctx.storage.uri("nih_cxr14", image_rel)
                        dest = ctx.storage.path(image_uri)
                        if dest.is_file():
                            count += 1
                            continue
                        dest = ctx.storage.ensure(image_uri)
                        source = tar.extractfile(member)
                        if source:
                            part = dest.with_suffix(dest.suffix + ".part")
                            part.write_bytes(source.read()); part.replace(dest); count += 1
            marker = ctx.storage.ensure(ctx.storage.uri("nih_cxr14", marker_rel))
            marker.write_text(str(count), encoding="utf-8")
            if not ctx.settings.nih_keep_archives: archive.unlink(missing_ok=True)
        self.root = root; self.labels = {r.get("Image Index", ""): r for r in csv.DictReader(meta.open(encoding="utf-8-sig", newline=""))}
        self.label_source = ctx.metadata_reference("nih_cxr14", "Data_Entry_2017_v2020.csv", "image_labels")
        self.splits = {}
        self.bounding_boxes = {}
        self.split_sources = {}
        self.box_sources = {}
        entries = ctx.storage.dataset_files("nih_cxr14")
        split_files = [(rel, path) for rel, path in entries if "/" not in rel and ("train_val_list" in path.name.lower() or path.name.lower() == "test_list.txt")]
        for relative, path in split_files:
            label = "test" if "test" in path.name.lower() else "train_val"
            reference = ctx.metadata_reference("nih_cxr14", relative, "source_split")
            for line in path.read_text(encoding="utf-8-sig", errors="replace").splitlines():
                if line.strip():
                    name = Path(line.strip()).name
                    self.splits[name] = label
                    self.split_sources[name] = reference
        bbox_files = [(rel, path) for rel, path in entries if "/" not in rel and "bbox" in path.name.lower() and path.suffix.lower() == ".csv"]
        for relative, path in bbox_files:
            reference = ctx.metadata_reference("nih_cxr14", relative, "bounding_boxes")
            with path.open(newline="", encoding="utf-8-sig", errors="replace") as stream:
                for row in csv.DictReader(stream):
                    name = row.get("Image Index") or row.get("image") or row.get("image_index")
                    if name:
                        self.bounding_boxes.setdefault(name, []).append(row)
                        self.box_sources.setdefault(name, {})[relative] = reference
        if not split_files:
            logger.warning("NIH source listing contains no official train_val_list/test_list files; Silver split remains null")
        if not bbox_files:
            logger.info("NIH source listing contains no bounding-box CSV; no box annotations will be emitted")

    def plan(self, ctx):
        metadata = [FilePlan("Data_Entry_2017_v2020.csv", LABEL_URL, role="label")]
        entries = ctx.storage.dataset_files("nih_cxr14")
        for rel_path, path in entries:
            if "/" not in rel_path and path.name != "Data_Entry_2017_v2020.csv" and (
                "train_val_list" in path.name.lower() or "test_list" in path.name.lower()
                or "bbox" in path.name.lower()
            ):
                metadata.append(FilePlan(rel_path, None, role="metadata"))
        yield RecordPlan("_metadata", None, metadata, "csv", modality="image")
        for rel_path, image in ((rel, path) for rel, path in entries if rel.startswith("images/") and path.suffix.lower() == ".png"):
            row = self.labels.get(image.name, {})
            findings = row.get("Finding Labels", "").split("|") if row else []
            sources = [self.label_source] if row else []
            if image.name in self.split_sources:
                sources.append(self.split_sources[image.name])
            sources.extend(self.box_sources.get(image.name, {}).values())
            attrs = {
                "finding_labels": findings,
                "finding_multihot": [label in findings for label in NIH_FINDINGS],
                "no_label_row": not bool(row),
                "view_position": row.get("View Position"),
                "follow_up": row.get("Follow-up #"),
                "patient_age": row.get("Patient Age"),
                "patient_gender": row.get("Patient Gender"),
                "original_width": row.get("OriginalImage[Width"),
                "original_height": row.get("Height]"),
                "pixel_spacing_x": row.get("OriginalImagePixelSpacing[x"),
                "pixel_spacing_y": row.get("y]"),
                "split": self.splits.get(image.name),
                "bounding_boxes": self.bounding_boxes.get(image.name, []),
                "dataset_metadata_sources": sources,
            }
            yield RecordPlan(image.stem, row.get("Patient ID"), [FilePlan(rel_path, None, role="image")], "png", attrs, "image")

    def enrich(self, plan, paths):
        image = next((path for relative, path in paths.items() if relative.lower().endswith(".png")), None)
        if image:
            header = read_png_header(image); plan.attrs.update({"width_px": header["width_px"], "height_px": header["height_px"], "png_bit_depth": header["bit_depth"], "png_color_type": header["color_type"]})
