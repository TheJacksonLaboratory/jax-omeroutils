"""Check one import directory against a single user-chosen OMERO project and dataset.

Same checks as check_imports.py (logs, OMERO, remaining images), but the
project and dataset columns in the spreadsheet are ignored: every row is
checked against the --project and --dataset given on the command line.
The spreadsheet is still used for filenames, OMERO user and OMERO group.

python check_imports_manual_omero.py --dir /nfs/dropbox/dropbox/<folder> \
    --project "My project" --dataset "My dataset" [-v]

Assisted-by: Claude Sonnet 5.5
"""
import argparse
import pathlib

from check_imports import (
    find_md_file,
    load_md_from_file,
    prettyprint_check_logs,
    prettyprint_check_omero,
    check_remaining_images,
)


def check_directory_single_dataset(import_directory, project, dataset, verbose=False):
    """Like check_imports.check_directory, but with one project/dataset for all rows"""
    try:
        md_df, omero_user, omero_group = load_md_from_file(
            find_md_file(import_directory), sheet_name="Submission Form")
    except Exception as e:
        print(e)
        return None

    # Override spreadsheet values so check_omero uses the submitted ones for every row
    md_df["project"] = project
    md_df["dataset"] = dataset

    image_filenames = md_df["filename"].tolist()
    image_extensions = set()
    for filename in image_filenames:
        filename_split = filename.split(".")
        image_extensions.add(filename_split[-1] if len(filename_split) > 1 else "None")
    print("OMERO group: {}, OMERO user: {}".format(omero_group, omero_user))
    print("OMERO project: {}, dataset: {} (applied to all rows)".format(project, dataset))
    print("Found {} images with extensions {} in spreadsheet".format(
        len(image_filenames), ", ".join(image_extensions)))
    logs_good, images_moved_dict = prettyprint_check_logs(
        import_directory, image_filenames, verbose=verbose)
    omero_good = prettyprint_check_omero(
        md_df, images_moved_dict, omero_group, omero_user, verbose=verbose)
    remaining_good = check_remaining_images(import_directory, verbose=verbose)
    return logs_good, omero_good, remaining_good


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description='Check one OMERO import directory against a single project and dataset')
    parser.add_argument('--dir', required=True, help='Import directory path to check')
    parser.add_argument('--project', required=True, help='OMERO project name to use for all rows')
    parser.add_argument('--dataset', required=True, help='OMERO dataset name to use for all rows')
    parser.add_argument('-v', '--verbose', action='store_true', help='Enable verbose output')
    args = parser.parse_args()
    dirpath = pathlib.Path(args.dir)
    if not dirpath.is_dir():
        raise FileNotFoundError("Provided directory path to check does not exist or is not a directory. "
                                "Make sure you map the volume first.")
    check_directory_single_dataset(args.dir, args.project, args.dataset, args.verbose)
