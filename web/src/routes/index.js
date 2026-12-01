const express = require('express');
const stagingService = require('../services/stagingService');
const etlService = require('../services/etlService');

const router = express.Router();

router.get('/', async (req, res, next) => {
  try {
    const [stats, activeJob, recentJobs] = await Promise.all([
      stagingService.getDashboardStats(),
      stagingService.getActiveCaptureJob(),
      stagingService.getRecentJobs(5),
    ]);
    res.render('dashboard', {
      title: 'Dashboard',
      stats,
      activeJob,
      recentJobs,
      flash: req.query.msg || null,
      flashType: req.query.type || 'info',
    });
  } catch (err) {
    next(err);
  }
});

router.get('/orderbook', async (req, res, next) => {
  try {
    const filter = {
      ticker: req.query.ticker || '',
      date: req.query.date || '',
    };
    const { rows, summary, depth } = await stagingService.getOrderbook(filter);
    res.render('orderbook', { title: 'Order Book (Staging)', rows, summary, depth, filter });
  } catch (err) {
    next(err);
  }
});

router.get('/broksum', async (req, res, next) => {
  try {
    const filter = {
      ticker: req.query.ticker || '',
      date: req.query.date || '',
    };
    const { rows, summary } = await stagingService.getBroksum(filter);
    res.render('broksum', { title: 'Broker Summary (Staging)', rows, summary, filter });
  } catch (err) {
    next(err);
  }
});

router.get('/log', async (req, res, next) => {
  try {
    const logs = await stagingService.getCaptureLogs();
    res.render('log', { title: 'Log Capture', logs });
  } catch (err) {
    next(err);
  }
});

router.get('/dwh', async (req, res, next) => {
  try {
    const dwh = await stagingService.getDwhSummary();
    res.render('dwh', { title: 'Data Warehouse', dwh });
  } catch (err) {
    next(err);
  }
});

router.post('/etl/run', async (req, res) => {
  try {
    const result = await etlService.runEtlPipeline();
    res.redirect(`/?msg=${encodeURIComponent(result.message)}&type=success`);
  } catch (err) {
    res.redirect(`/?msg=${encodeURIComponent('ETL Gagal: ' + err.message)}&type=danger`);
  }
});

router.post('/capture/broksum', async (req, res) => {
  try {
    const scope = req.body.scope || 'ALL';
    const ticker = scope === 'SINGLE' ? req.body.ticker : null;
    // Manual trigger from web button defaults to forceRun=true so it always proceeds
    const forceRun = req.body.force !== undefined
      ? (req.body.force === 'true' || req.body.force === 'on' || req.body.force === true)
      : true;

    const result = await stagingService.enqueueBroksumJob({
      ticker,
      forceRun,
      triggeredBy: 'WEB_MANUAL',
    });

    const msgType = result.success ? 'success' : 'warning';
    res.redirect(`/?msg=${encodeURIComponent(result.message)}&type=${msgType}`);
  } catch (err) {
    res.redirect(`/?msg=${encodeURIComponent('Gagal enqueue capture: ' + err.message)}&type=danger`);
  }
});

router.get('/api/job-status', async (req, res) => {
  try {
    const [activeJob, recentJobs] = await Promise.all([
      stagingService.getActiveCaptureJob(),
      stagingService.getRecentJobs(3),
    ]);
    res.json({ activeJob, recentJobs });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
