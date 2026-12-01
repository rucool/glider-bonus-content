#! /bin/bash
# written by J Engdahl on November 5 2026

. ~/.bashrc;

app=$(basename $0);

# Where things are (found automatically): mail_report.sh sits next to this script; the python scripts are either in
# the same folder (everything in one folder), in scripts/ beside this script's folder (this repo: scripts/ + sh/),
# or in the folder above it (a copy with the .sh files in a sh/ subfolder)
sh_dir="$(cd "$(dirname "$0")" && pwd)";
base_dir="$(dirname "$sh_dir")";
if [ -f "$sh_dir/check_dac_flow.py" ]; then scripts_dir="$sh_dir";
elif [ -d "$base_dir/scripts" ]; then scripts_dir="$base_dir/scripts";
else scripts_dir="$base_dir"; fi

# Default values - fill these in on your copy
OUT_DIR=/PATH/TO/OUTPUT/DIR;                   # reports, text summaries and dated copies (reports/) go here
conda_env='glider-bonus-content';
email='email1@domain.edu, email2@domain.com';
web_dir='';                                    # optional, e.g. /PATH/TO/WEB/DIR - '' = no web copy
web_url='';                                    # URL web_dir is served at, e.g. https://URL/TO/WEB/DIR
erddapgraph_dir=/PATH/TO/erddapgraph;          # clone of https://github.com/kerfoot/erddapgraph (deployment summaries)
# Box: a Box folder's email upload address (folder settings: "Allow uploads to this folder via email") files an
# emailed attachment into that one folder - it can't create or pick subfolders. So each project's Box folder is made
# once by hand, with email uploads on, and its address listed here under the project's folder name (as in
# glider_deployment_summary/, e.g. NYSERDA_GLIDE). Projects not listed go to box_email (the default folder), and
# the email says so. '' / empty = no Box upload. Keep the real addresses out of git.
box_email='';
declare -A box_project_emails=(
    # ["NYSERDA_GLIDE"]='folder_address@u.box.com'
);

# Usage message
USAGE="
NAME
    $app - run a glider server check and email the HTML report

SYNOPSIS
    $app [-h] [-e ENVIRONMENT] [-d OUT_DIR] [-m EMAIL] [-w WEB_DIR] [-u WEB_URL] [CHECK]

DESCRIPTION

    Run one of the glider server checks, save the HTML report (plus a dated
    copy in OUT_DIR/reports/), copy it to a web folder, and email it through
    the server's sendmail (sh/mail_report.sh): a link to the web copy and the
    text summary in the body, the HTML attached.

    CHECK
        dac       daily DAC data-flow check (check_dac_flow.py) [Default]. Deployments
                  recovered since the last run each get a one-page summary
                  (recovered_deployment_summary.py), PDF + Word, in
                  OUT_DIR/glider_deployment_summary/<project>/; the Word file is emailed to
                  the project's Box folder (box_project_emails / box_email) and listed in
                  the email. Summaries are not put in WEB_DIR (reports only).
        realtime  realtime old vs new (compare_server_availability.py)

    -h
        show help message

    -e ENVIRONMENT
        alternate conda environment [Default=$conda_env]

    -d OUT_DIR
        folder for the reports [Default=$OUT_DIR]

    -m EMAIL
        where to send the report [Default=$email]

    -w WEB_DIR
        web folder the report is copied to; '' = don't copy [Default=$web_dir]

    -u WEB_URL
        URL that WEB_DIR is served at, for the link in the email [Default=$web_url]
";

# Process options
while getopts "he:d:m:w:u:" option
do
    case "$option" in
        "h")
            echo -e "$USAGE";
            exit 0;
            ;;
        "e")
            conda_env="$OPTARG";
            ;;
        "d")
            OUT_DIR="$OPTARG";
            ;;
        "m")
            email="$OPTARG";
            ;;
        "w")
            web_dir="$OPTARG";
            ;;
        "u")
            web_url="$OPTARG";
            ;;
        "?")
            echo -e "$USAGE" >&2;
            exit 1;
            ;;
    esac
done

# Remove options from $@
shift $((OPTIND-1));

check="${1:-dac}";
case "$check" in
    "dac")
        script='check_dac_flow.py'; args=''; name='dac_flow'; subject='Glider DAC flow';
        ;;
    "realtime")
        script='compare_server_availability.py'; args='--check realtime'; name='realtime'; subject='Glider realtime old vs new';
        ;;
    *)
        echo "ERROR: unknown CHECK '$check' (use dac or realtime)" >&2;
        echo -e "$USAGE" >&2;
        exit 1;
        ;;
esac

# Activate the conda environment
conda activate $conda_env;
# Exit if failed to activate python environment
[ "$?" -ne 0 ] && exit 1;

mkdir -p "$OUT_DIR/reports";
cd "$OUT_DIR" || exit 1;

echo "$(date +"%Y-%m-%d %H:%M:%S"): Running $check check";
python ${scripts_dir}/$script $args --html ${name}_report.html --archive-dir reports > ${name}_last.txt 2>&1;
status=$?;
echo "$(date +"%Y-%m-%d %H:%M:%S"): Finished $check check (exit $status)";

# Recovered deployments (dac check): check_dac_flow.py lists the newly recovered ones in recovered_today.txt. For
# each: make the one-page summary (recovered_deployment_summary.py puts the PDF and Word file in
# glider_deployment_summary/<project>/), email the Word file to that project's Box folder, and list it in the email.
# The summaries are not put on the web page (that's for the DAC flow and server comparison reports only).
if [ "$check" == "dac" ] && [ "$status" -eq 0 ] && [ -s recovered_today.txt ]; then
    mkdir -p glider_deployment_summary;
    echo "" >> ${name}_last.txt;
    echo "Deployment summaries:" >> ${name}_last.txt;
    for dep in $(cat recovered_today.txt); do
        echo "$(date +"%Y-%m-%d %H:%M:%S"): Making deployment summary for $dep";
        if PYTHONPATH="${erddapgraph_dir}:${PYTHONPATH}" python ${scripts_dir}/recovered_deployment_summary.py \
               $dep -o glider_deployment_summary >> glider_deployment_summary/summary.log 2>&1 \
           && pdf=$(ls -t glider_deployment_summary/*/${dep}_summary.pdf 2>/dev/null | head -1) && [ -n "$pdf" ]; then
            project=$(basename "$(dirname "$pdf")");
            echo "  $dep (project folder $project):" >> ${name}_last.txt;
            echo "    made $OUT_DIR/$pdf" >> ${name}_last.txt;

            # Word file -> the project's Box folder (or the default one, with a note)
            docx=${pdf%.pdf}.docx;
            if [ -f "$docx" ]; then
                echo "    Word version: $OUT_DIR/$docx" >> ${name}_last.txt;
                box_to="${box_project_emails[$project]:-$box_email}";
                if [ -n "$box_to" ]; then
                    echo "Recovered deployment summary for $dep ($project), from the daily glider DAC check." > box_body.txt;
                    if sh ${sh_dir}/mail_report.sh "$dep deployment summary" "$box_to" box_body.txt "$docx"; then
                        if [ -n "${box_project_emails[$project]}" ]; then
                            echo "    emailed $(basename "$docx") to the $project Box folder" >> ${name}_last.txt;
                        else
                            echo "    emailed $(basename "$docx") to the DEFAULT Box folder - no Box folder set up for" \
                                 "project $project yet (make it in Box, turn on email uploads, add its address to" \
                                 "box_project_emails in run_glider_check.sh)" >> ${name}_last.txt;
                        fi
                    else
                        echo "    (could not email $(basename "$docx") to Box)" >> ${name}_last.txt;
                    fi
                fi
            fi
        else
            echo "  $dep: FAILED - see $OUT_DIR/glider_deployment_summary/summary.log" >> ${name}_last.txt;
        fi
    done
fi

# Copy the report to the web folder (same name each run, so the link always shows the latest) and put the link at
# the top of the email body. Only a fresh report is copied - if the check failed, the web copy is left as it was.
body=${name}_last.txt;
if [ -n "$web_dir" ]; then
    body=${name}_email.txt;
    if [ "$status" -ne 0 ]; then
        echo "(the check failed - web copy NOT updated, so the link would show an older report; see the error below)" > $body;
        echo "$(date +"%Y-%m-%d %H:%M:%S"): Check failed - web copy not updated";
    elif mkdir -p "$web_dir" && cp ${name}_report.html "$web_dir/" && chmod a+r "$web_dir/${name}_report.html"; then
        echo "View in browser: $web_url/${name}_report.html" > $body;
        echo "$(date +"%Y-%m-%d %H:%M:%S"): Copied report to $web_dir";
    else
        echo "(could not copy the report to the web folder $web_dir - the link would show an older report; the attachment is current)" > $body;
        echo "$(date +"%Y-%m-%d %H:%M:%S"): Could not copy report to $web_dir" >&2;
    fi
    echo "" >> $body;
    cat ${name}_last.txt >> $body;
fi

# Email even if the check failed - the body then holds the error
sh ${sh_dir}/mail_report.sh "$subject $(date +%F)" "$email" $body ${name}_report.html;
echo "$(date +"%Y-%m-%d %H:%M:%S"): Emailed $email";
echo " "
