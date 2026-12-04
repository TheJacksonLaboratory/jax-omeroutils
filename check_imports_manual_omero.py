"""Check one import directory against a single user-chosen OMERO project and dataset.

Same checks as check_imports.py (logs, OMERO, remaining images), but the
project and dataset columns in the spreadsheet are ignored: every row is
checked against the --project and --dataset given on the command line.
The spreadsheet is still used for filenames, OMERO user and OMERO group,
unless --group is given, which overrides the spreadsheet's group.

python check_imports_manual_omero.py --dir /nfs/dropbox/dropbox/<folder> \
    --project "My project" --dataset "My dataset" [-v]

Instead of --project/--dataset, pass --all-datasets to check every image that
is in the OMERO group (from the spreadsheet), including images not in any dataset.
python check_imports_manual_omero.py --dir /nfs/dropbox/dropbox/<folder> --all-datasets [-v]

Assisted-by: Claude Sonnet 5.5
"""
import argparse
import pathlib

from omero.sys import Parameters
import check_imports
from check_imports import (
    find_md_file,
    load_md_from_file,
    prettyprint_check_logs,
    prettyprint_check_omero,
    check_remaining_images,
)


_group_filepaths_cache = {}


def get_image_filepaths_all_datasets(conn, project_name=None, dataset_name=None):
    """Drop-in for check_imports.get_image_filepaths that ignores project and
    dataset and returns (clientPath, image name) for every image in the
    connection's group, including images not in any dataset. Queried once and cached, since the result is the
    same for every spreadsheet row.
    """
    key = id(conn)
    if key not in _group_filepaths_cache:
        results = conn.getQueryService().projection(
            "SELECT DISTINCT uf.clientPath, i.name, i.id FROM Image i"
            " JOIN i.fileset f"
            " JOIN f.usedFiles uf",
            Parameters(),
            conn.SERVICE_OPTS
        )
        _group_filepaths_cache[key] = [(r[0].val, r[1].val) for r in results]
    return _group_filepaths_cache[key]


def check_directory_single_dataset(import_directory, project=None, dataset=None,
                                   verbose=False, all_datasets=False, group=None):
    """Like check_imports.check_directory, but with one project/dataset for all rows,
    or (all_datasets=True) all datasets in the group"""
    try:
        md_df, omero_user, omero_group = load_md_from_file(
            find_md_file(import_directory), sheet_name="Submission Form")
    except Exception as e:
        print(e)
        return None

    if group:
        omero_group = group  # overrides the spreadsheet's OMERO group
    # Override spreadsheet values so check_omero uses the submitted ones for every row
    if all_datasets:
        md_df["project"] = "(all)"
        md_df["dataset"] = "(all)"
        # check_omero looks this up in check_imports' namespace
        check_imports.get_image_filepaths = get_image_filepaths_all_datasets
    else:
        md_df["project"] = project
        md_df["dataset"] = dataset

    image_filenames = md_df["filename"].tolist()
    image_extensions = set()
    for filename in image_filenames:
        filename_split = filename.split(".")
        image_extensions.add(filename_split[-1] if len(filename_split) > 1 else "None")
    print("OMERO group: {}{}, OMERO user: {}".format(
        omero_group, " (overrides spreadsheet)" if group else "", omero_user))
    if all_datasets:
        print("OMERO project/dataset: checking all images in group (including orphans)")
    else:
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
    parser.add_argument('--project', help='OMERO project name to use for all rows')
    parser.add_argument('--dataset', help='OMERO dataset name to use for all rows')
    parser.add_argument('--group', help='OMERO group name; overrides the group in the spreadsheet')
    parser.add_argument('--all-datasets', action='store_true',
                        help='Check all datasets in the group instead of one project/dataset')
    parser.add_argument('-v', '--verbose', action='store_true', help='Enable verbose output')
    args = parser.parse_args()
    if args.all_datasets:
        if args.project or args.dataset:
            parser.error("--all-datasets cannot be combined with --project or --dataset")
    elif not (args.project and args.dataset):
        parser.error("provide both --project and --dataset, or use --all-datasets")
    dirpath = pathlib.Path(args.dir)
    if not dirpath.is_dir():
        raise FileNotFoundError("Provided directory path to check does not exist or is not a directory. "
                                "Make sure you map the volume first.")
    check_directory_single_dataset(args.dir, args.project, args.dataset,
                                   args.verbose, args.all_datasets, args.group)
