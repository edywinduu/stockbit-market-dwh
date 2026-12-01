const express = require('express');
const marketService = require('../services/marketService');

const router = express.Router();

router.get('/', async (req, res, next) => {
  try {
    const [stats, activeJob, recentJobs] = await Promise.all([
      marketService.getDashboardStats(),
      marketService.getActiveCaptureJob(),
      marketService.getRecentJobs(5),
    ]);
    res.render('dashboard', {
      title: 'Dashboard Capture',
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
    const { rows, summary, depth } = await marketService.getOrderbook(filter);
    res.render('orderbook', { title: 'Order Book', rows, summary, depth, filter });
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
    const { rows, summary } = await marketService.getBroksum(filter);
    res.render('broksum', { title: 'Broker Summary', rows, summary, filter });
  } catch (err) {
    next(err);
  }
});

router.get('/log', async (req, res, next) => {
  try {
    const logs = await marketService.getCaptureLogs();
    res.render('log', { title: 'Log Capture', logs });
  } catch (err) {
    next(err);
  }
});

router.post('/capture/broksum', async (req, res) => {
  try {
    const scope = req.body.scope || 'ALL';
    const ticker = scope === 'SINGLE' ? req.body.ticker : null;
    const forceRun = req.body.force !== undefined
      ? (req.body.force === 'true' || req.body.force === 'on' || req.body.force === true)
      : true;

    const result = await marketService.enqueueBroksumJob({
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
      marketService.getActiveCaptureJob(),
      marketService.getRecentJobs(3),
    ]);
    res.json({ activeJob, recentJobs });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
