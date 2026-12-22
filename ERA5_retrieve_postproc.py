#!/usr/bin/env python3

# basic python3 scripts to retrieve ERA5 data from the CDS, to replace old Bash scripts
# Parallel retrieval is done as a function of the years (set nprocs)
# A single variable at time can be retrieved
# Data are downloaded in grib and then archived in netcdf4 zip using CDO bindings
# Monthly means as well as hourly data can be downloaded
# Multiple grids are supported
# Both surface variables and pressure levels are supported.
# Support for area selection has been included
# @ Author: Paolo Davini, CNR-ISAC, Jun 2022

import os
import sys
from pathlib import Path
from cdo import Cdo
import shutil
from multiprocessing import Process
import glob

from CDS_retriever import year_retrieve, year_convert, create_filename, first_last_year, which_new_years_download
from config import parser, load_config, print_config


cdo = Cdo()


def main():

    # Call argument parser
    args = parser()

    if args.config:

        # Load YAML file
        config = load_config(args.config)

        # Print a description of the loaded configuration
        print_config(config)

        # Translate the configuration on local variables
        tmpdir = config['tmpdir']
        storedir = config['storedir']
        dataset = config['dataset']
        product_type = config['product_type']
        varlist = config['varlist']
        year1 = config['year']['begin']
        year2 = config['year']['end']
        update = config['year']['update']
        freq = config['freq']
        levelout = config['levelout']
        grid = config['grid']
        area = config['area']
        n_years = config['n_years']
        download_request = config['download_request']
        parallel_requests = config['parallel_requests']
        do_retrieve = config['do_retrieve']
        do_postproc = config['do_postproc']
        do_align = config['do_align']

        # Override config with command line args
        if args.n_years:
            print(f"Overriding YAML nprocs ({config['n_years']}) with command-line arg ({args.n_years})")
            n_years = args.n_years
        if args.update:
            print(f"Overriding YAML update ({config['year']['update']}) with command-line arg ({args.update})")
            update = args.update
        if args.variable:
            print(f"Overriding YAML variable ({config['varlist']}) with command-line arg ({args.variable})")
            varlist = [args.variable]
        if args.levelout:
            print(f"Overriding YAML variable ({config['levelout']}) with command-line arg ({args.levelout})")
            levelout = args.levelout
        if args.outputdir:
            storedir = args.outputdir
        if args.tmpdir:
            tmpdir = args.tmpdir


        # safecheck
        if isinstance(varlist, str):
            varlist = [varlist]

        for var in varlist:

            if update:
                print("Update flag is true, detection of years...")
                year1, year2 = which_new_years_download(storedir, dataset, var, freq, grid, levelout, area)
                print(f"Download from {year1} to {year2}")
                if year1 > year2:
                    print('Everything you want has been already downloaded, disabling retrieve...')
                    do_retrieve = False
                    if (freq == 'mon'):
                        print('Everything you want has been already postprocessed, disabling postproc...')
                        do_postproc = False

            # create list of years
            years = [str(i) for i in range(year1, year2+1)]

            # define the out dir and file
            savedir = Path(tmpdir, var)
            print(f'Creating directory {savedir} if it does not exist')
            Path(savedir).mkdir(parents=True, exist_ok=True)

            # retrieve block
            if do_retrieve:

                # loop on the years, one process for each request
                processes = []
                yearlist = [years[i:i + n_years] for i in range(0, len(years), n_years)]
                for lyears in yearlist:
                    print(f"Working on years {lyears}\n")
                    p = Process(target=year_retrieve, args=(dataset, product_type, var, freq, lyears, grid, levelout,
                                                            area, savedir, download_request))
                    p.start()
                    processes.append(p)

                    # one request at a time: wait for its end, and do not send the next one if it failed
                    if not parallel_requests:
                        p.join()
                        if p.exitcode != 0:
                            break

                # wait for all the processes to end
                for process in processes:
                    process.join()

                if any(process.exitcode != 0 for process in processes):
                    sys.exit('Retrieve failed, see the error above. Aborting...')

            #
            if do_postproc:

                cdo.debug = True

                print('Running postproc...')
                destdir = Path(storedir, var, freq)
                Path(destdir).mkdir(parents=True, exist_ok=True)

                # loop on the years create the parallel process for a fast conversion
                processes = []
                yearlist = [years[i:i + n_years] for i in range(0, len(years), n_years)]
                for lyears in yearlist:
                    print('Conversion of ' + str(lyears))
                    filename = create_filename(dataset, var, freq, grid, levelout, area, lyears[0], lyears[-1])
                    infile = Path(savedir, filename + '.grib')
                    outfile = Path(destdir, filename + '.nc')
                    print(f'Converting {infile} to {outfile}')
                    p = Process(target=year_convert, args=(infile, outfile))
                    # p = Process(target=cdo.copy, args=(infile, outfile, '-f nc4 -z zip'))
                    p.start()
                    processes.append(p)

                # wait for all the processes to end
                for process in processes:
                    process.join()

                print('Conversion complete!')

                # extra processing for monthly data
                if freq == "mon":
                    print('Extra processing for monthly...')

                    filepattern = str(Path(destdir, create_filename(dataset, var, freq, grid, levelout, area, '????', '????') + '.nc'))
                    first_year, last_year = first_last_year(filepattern)

                    if update:
                        # check if big file exists
                        bigfile = str(Path(destdir, create_filename(dataset, var, freq,
                                      grid, levelout, area, '????', '????') + '.nc'))
                        filebase = glob.glob(bigfile)
                        first_year, _ = first_last_year(bigfile)
                        filepattern = filebase + glob.glob(filepattern)

                    mergefile = str(Path(destdir, create_filename(dataset, var, freq, grid,
                                    levelout, area, first_year, last_year) + '.nc'))
                    print(mergefile)
                    if os.path.exists(mergefile):
                        print(f'Removing existing file {mergefile}...')
                        os.remove(mergefile)
                    print(f'Merging together into {mergefile}...')
                    cdo.cat(input=filepattern, output=mergefile, options='-f nc4 -z zip')
                    if isinstance(filepattern, str):
                        loop = glob.glob(filepattern)
                    else:
                        loop = filepattern
                    print(loop)
                    for f in loop:
                        if f != mergefile:
                            os.remove(f)

                    # HACK: set a common time axis for monthly data (roll back cumulated by 6hours). useful for catalog xarray loading
                    if do_align:
                        print('Aligningment required...')
                        first_time = cdo.showtime(input=f'-seltimestep,1 {mergefile}')[0]
                        if first_time != '00:00:00':
                            tempfile = str(Path(tmpdir, 'temp_align.nc'))
                            shutil.move(mergefile, tempfile)
                            cdo.shifttime('-6hours', input=tempfile, output=mergefile, options='-f nc4 -z zip')
                            os.remove(tempfile)

                # extra processing for daily data
                else:
                    print('Extra processing for daily and 3/6 hrs...')
                    daydir, mondir = [Path(storedir, var, x) for x in ['day', 'mon']]
                    Path(daydir).mkdir(parents=True, exist_ok=True)
                    Path(mondir).mkdir(parents=True, exist_ok=True)

                    filepattern = Path(destdir, create_filename(dataset, var, freq, grid, levelout, area, '????', '????') + '.nc')
                    first_year, last_year = first_last_year(filepattern)

                    dayfile = str(Path(daydir, create_filename(dataset, var, 'day', grid,
                                  levelout, area, first_year, last_year) + '.nc'))
                    print(f'Creating daily file {dayfile}...')
                    # monfile = str(Path(mondir, create_filename(var, 'mon', grid, levelout, area, first_year + '-' + last_year) + '.nc'))

                    if os.path.exists(dayfile):
                        os.remove(dayfile)

                    cdo.daymean(input='-cat ' + str(filepattern), 
                                output=dayfile, options='-f nc4 -z zip')
                    # cdo.monmean(input = dayfile, output = monfile, options = '-f nc4 -z zip')

    else:
        sys.exit('Error in loading the configuration!')

    return


if __name__ == "__main__":
    main()
