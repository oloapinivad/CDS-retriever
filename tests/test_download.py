import shutil
from pathlib import Path

import pytest

from cds_retriever import runner
from cds_retriever import download as dl
from cds_retriever.cdo_utils import ntime


class FakeCdo:
    def cat(self, input, output):
        Path(output).write_text(input)


@pytest.fixture
def fake_backend(monkeypatch):
    requests = []

    def fake_download(name, request, target, retries=3, client=None):
        requests.append((name, request))
        Path(target).write_text('grib')

    monkeypatch.setattr(dl, 'get_client', lambda: None)
    monkeypatch.setattr(dl, 'download', fake_download)
    monkeypatch.setattr(dl, 'is_file_complete', lambda f, n: Path(f).exists())
    monkeypatch.setattr(dl, 'get_cdo', FakeCdo)
    return requests


def test_year_retrieve_monthly(tmp_path, fake_backend):
    out = dl.year_retrieve('ERA5', 'temperature', '1hr', 2000, 'full', 'plev37', 'global', tmp_path,
                           request='monthly')
    assert out == tmp_path / 'ERA5_temperature_1hr_full_plev37_2000.grib'
    assert len(fake_backend) == 12
    assert fake_backend[0][1]['month'] == ['01']
    # monthly chunks are concatenated in order and removed
    assert out.read_text().split()[0].endswith('_month01.grib')
    assert sorted(p.name for p in tmp_path.iterdir()) == [out.name]


def test_year_retrieve_skips_complete(tmp_path, fake_backend):
    (tmp_path / 'ERA5_tp_mon_full_sfc_2000.grib').write_text('done')
    dl.year_retrieve('ERA5', 'tp', 'mon', 2000, 'full', 'sfc', 'global', tmp_path)
    assert fake_backend == []


def test_month_retrieve(tmp_path, fake_backend):
    out = dl.month_retrieve('ERA5', 'temperature', '1hr', '2000', '03', 'full', 'plev37', 'global', tmp_path)
    assert out == tmp_path / 'ERA5_temperature_1hr_full_plev37_2000_month03.grib'
    assert len(fake_backend) == 1 and fake_backend[0][1]['month'] == ['03']
    # complete chunks are not downloaded again
    dl.month_retrieve('ERA5', 'temperature', '1hr', '2000', '03', 'full', 'plev37', 'global', tmp_path)
    assert len(fake_backend) == 1


def test_concat_months(tmp_path, fake_backend):
    yearfile = tmp_path / 'ERA5_tp_1hr_full_sfc_2000.grib'
    for month in range(1, 12):
        (tmp_path / f'ERA5_tp_1hr_full_sfc_2000_month{month:02d}.grib').write_text('grib')
    with pytest.raises(RuntimeError, match='month12'):
        dl.concat_months('ERA5', 'tp', '1hr', '2000', 'full', 'sfc', 'global', tmp_path)
    assert not yearfile.exists() and len(list(tmp_path.iterdir())) == 11

    (tmp_path / 'ERA5_tp_1hr_full_sfc_2000_month12.grib').write_text('grib')
    out = dl.concat_months('ERA5', 'tp', '1hr', '2000', 'full', 'sfc', 'global', tmp_path)
    assert out == yearfile
    assert [p.name for p in tmp_path.iterdir()] == [yearfile.name]
    assert yearfile.read_text().split()[-1].endswith('_month12.grib')


def serial_run(func, jobs, nprocs):
    """In-process replacement of run_parallel, so that monkeypatching works"""
    failures = {}
    for label, kwargs in jobs:
        try:
            func(**kwargs)
        except Exception as exc:
            failures[label] = exc
    return failures


@pytest.fixture
def config():
    return dict(dataset='ERA5', freq='1hr', grid='full', levelout='plev37', area='global',
                product_type='reanalysis', retries=1, nprocs=10)


def test_retrieve_variable_monthly(tmp_path, fake_backend, config, monkeypatch):
    calls = []

    def recording_run(func, jobs, nprocs):
        calls.append((func.__name__, [label for label, _ in jobs]))
        return serial_run(func, jobs, nprocs)

    monkeypatch.setattr(runner, 'run_parallel', recording_run)
    (tmp_path / 'ERA5_t_1hr_full_plev37_2000.grib').write_text('done')
    (tmp_path / 'ERA5_t_1hr_full_plev37_2001_month05.grib').write_text('grib')

    failures = runner.retrieve_variable(config, 't', ['2000', '2001', '2002'], 'monthly', tmp_path)
    assert failures == {}
    # complete years are skipped, all the other months go to the pool at once
    assert calls[0][0] == 'month_retrieve' and len(calls[0][1]) == 24
    assert calls[1] == ('concat_months', ['t 2001 concat', 't 2002 concat'])
    # the complete chunk of May 2001 is not downloaded again
    assert len(fake_backend) == 23
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        f'ERA5_t_1hr_full_plev37_{y}.grib' for y in ('2000', '2001', '2002')]


def test_retrieve_variable_monthly_failure(tmp_path, fake_backend, config, monkeypatch):
    monkeypatch.setattr(runner, 'run_parallel', serial_run)
    original = dl.download

    def flaky_download(name, request, target, retries=3, client=None):
        if request['year'] == ['2001'] and request['month'] == ['07']:
            raise RuntimeError('CDS error')
        original(name, request, target, retries=retries, client=client)

    monkeypatch.setattr(dl, 'download', flaky_download)
    failures = runner.retrieve_variable(config, 't', ['2000', '2001'], 'monthly', tmp_path)
    assert list(failures) == ['t 2001-07 retrieve']
    # the complete year is concatenated, the chunks of the failed one are kept
    assert (tmp_path / 'ERA5_t_1hr_full_plev37_2000.grib').exists()
    assert not (tmp_path / 'ERA5_t_1hr_full_plev37_2001.grib').exists()
    assert len(list(tmp_path.glob('*2001_month*.grib'))) == 11


def test_retrieve_variable_yearly(tmp_path, fake_backend, config, monkeypatch):
    monkeypatch.setattr(runner, 'run_parallel', serial_run)
    assert runner.retrieve_variable(config, 't', ['2000', '2001'], 'yearly', tmp_path) == {}
    assert [r[1]['month'] for r in fake_backend] == [[f'{m:02d}' for m in range(1, 13)]] * 2


def test_download_retries(tmp_path, monkeypatch):
    monkeypatch.setattr(dl.time, 'sleep', lambda s: None)

    class FlakyClient:
        calls = 0

        def retrieve(self, name, request, target):
            self.calls += 1
            Path(target).write_text('partial')
            if self.calls < 2:
                raise ConnectionError('boom')

    client = FlakyClient()
    target = dl.download('x', {}, tmp_path / 'f.grib', retries=3, client=client)
    assert client.calls == 2 and target.read_text() == 'partial'
    assert not (tmp_path / 'f.grib.part').exists()

    class BrokenClient:
        def retrieve(self, name, request, target):
            Path(target).write_text('partial')
            raise ConnectionError('boom')

    with pytest.raises(RuntimeError, match='after 2 attempts'):
        dl.download('x', {}, tmp_path / 'g.grib', retries=2, client=BrokenClient())
    assert list(tmp_path.glob('g.grib*')) == []


def test_unzip_single(tmp_path):
    """A zip with a single file (as the CDS may deliver netCDF) is replaced by that file"""
    import zipfile
    target = tmp_path / 'data.nc.part'
    with zipfile.ZipFile(target, 'w') as archive:
        archive.writestr('data_stream-oper.nc', b'netcdf')
    dl.unzip(target)
    assert target.read_bytes() == b'netcdf'
    dl.unzip(target)  # not a zip: unchanged
    assert target.read_bytes() == b'netcdf'


def heat_day(path, day, hours=24):
    """Daily netCDF file of hourly UTCI, as delivered by the CDS for ERA5-HEAT"""
    netCDF4 = pytest.importorskip('netCDF4')
    np = pytest.importorskip('numpy')
    with netCDF4.Dataset(path, 'w') as nc:
        nc.createDimension('time', None)
        time = nc.createVariable('time', 'f8', ('time',))
        time.setncatts({'standard_name': 'time', 'units': 'hours since 2000-1-1 00:00:00',
                        'calendar': 'proleptic_gregorian', 'axis': 'T'})
        time[:] = [24 * (day - 1) + h for h in range(hours)]
        for dim, axis, units in (('lat', [46.0, 45.75], 'degrees_north'), ('lon', [7.0, 7.25, 7.5], 'degrees_east')):
            nc.createDimension(dim, len(axis))
            var = nc.createVariable(dim, 'f8', (dim,))
            var.setncatts({'standard_name': 'latitude' if dim == 'lat' else 'longitude', 'units': units})
            var[:] = axis
        utci = nc.createVariable('utci', 'f4', ('time', 'lat', 'lon'), fill_value=np.float32(-9e33))
        utci[:] = 290 + day + np.zeros((hours, 2, 3), 'f4')


@pytest.mark.skipif(not shutil.which('cdo'), reason='needs cdo')
def test_unzip_merges_daily_files(tmp_path):
    """ERA5-HEAT: a zip with one netCDF file per day becomes a single file, sorted in time"""
    import zipfile
    target = tmp_path / 'heat.nc.part'
    with zipfile.ZipFile(target, 'w') as archive:
        for day in (2, 1):
            heat_day(tmp_path / f'day{day}.nc', day)
            archive.write(tmp_path / f'day{day}.nc', f'ECMWF_utci_2000070{day}_v1.1_con.nc')
    dl.unzip(target)
    assert ntime(target) == 48
    assert sorted(p.name for p in tmp_path.iterdir()) == ['day1.nc', 'day2.nc', 'heat.nc.part']


@pytest.mark.skipif(not shutil.which('cdo'), reason='needs cdo')
def test_unzip_merges_a_year(tmp_path):
    """A year of daily files in a deep directory: the command line is too long for the netCDF history"""
    import zipfile
    deep = tmp_path / ('d' * 120) / ('e' * 120)
    deep.mkdir(parents=True)
    target = deep / 'heat.nc.part'
    with zipfile.ZipFile(target, 'w') as archive:
        for day in range(1, 301):
            heat_day(tmp_path / 'day.nc', day, hours=1)
            archive.write(tmp_path / 'day.nc', f'ECMWF_utci_{day:04d}_v1.1_con.area-subset.46.10.44.7.nc')
    dl.unzip(target)
    assert ntime(target) == 300


def test_month_file_keeps_suffix():
    assert dl.month_file(Path('x/ERA5_t_day_full_sfc_2000.nc'), '03').name == 'ERA5_t_day_full_sfc_2000_month03.nc'
    assert dl.month_file(Path('x/ERA5_t_mon_full_sfc_2000.grib'), '03').name == 'ERA5_t_mon_full_sfc_2000_month03.grib'


def test_ntime_skips_cdo_warnings(monkeypatch):
    """GRIB2 monthly means of ERA5-Land: CDO prints a warning before the number of steps"""
    from cds_retriever import cdo_utils

    class WarningCdo:
        def ntime(self, input, options):
            return ['cdi  gribapiGetTsteptype: Time stepType avgd unsupported, set to instant!', '12']

    monkeypatch.setattr(cdo_utils, 'get_cdo', lambda: WarningCdo())
    assert cdo_utils.ntime('f.grib') == 12


@pytest.mark.parametrize('steps, complete', [(2925, True), (2924, False)])
def test_ensemble_year_counts_times_not_members(tmp_path, monkeypatch, steps, complete):
    """Without ecCodes, CDO counts the ten ensemble members as separate time steps."""
    from cds_retriever import cdo_utils

    class EnsembleCdo:
        def ntime(self, input, options):
            return [str(steps if '--eccodes' in options.split() else 10 * steps)]

    monkeypatch.setattr(cdo_utils, 'get_cdo', lambda: EnsembleCdo())
    args = (tmp_path, 'ERA5', 'total_precipitation', '3hrs', 'full', 'sfc', 'global', '1940')
    dl.year_file(*args).touch()
    assert dl.is_year_complete(*args) is complete
