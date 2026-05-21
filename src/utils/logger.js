/**
 * Custom console logger for premium terminal visuals.
 * Provides distinct styles for publishers, workers, errors, and system events.
 */

const ANSI_COLORS = {
  reset: '\x1b[0m',
  bright: '\x1b[1m',
  dim: '\x1b[2m',
  underscore: '\x1b[4m',
  blink: '\x1b[5m',
  reverse: '\x1b[7m',
  hidden: '\x1b[8m',

  fgBlack: '\x1b[30m',
  fgRed: '\x1b[31m',
  fgGreen: '\x1b[32m',
  fgYellow: '\x1b[33m',
  fgBlue: '\x1b[34m',
  fgMagenta: '\x1b[35m',
  fgCyan: '\x1b[36m',
  fgWhite: '\x1b[37m',

  bgBlack: '\x1b[40m',
  bgRed: '\x1b[41m',
  bgGreen: '\x1b[42m',
  bgYellow: '\x1b[43m',
  bgBlue: '\x1b[44m',
  bgMagenta: '\x1b[45m',
  bgCyan: '\x1b[46m',
  bgWhite: '\x1b[47m',
};

function getTimestamp() {
  return new Date().toISOString().replace('T', ' ').substring(0, 19);
}

const logger = {
  system: (message) => {
    console.log(
      `${ANSI_COLORS.fgCyan}[SYSTEM] [${getTimestamp()}] ⚙️  ${message}${ANSI_COLORS.reset}`
    );
  },
  
  publisher: (service, message) => {
    console.log(
      `${ANSI_COLORS.fgGreen}${ANSI_COLORS.bright}[PUBLISHER] [${service}] [${getTimestamp()}] 📥 ${message}${ANSI_COLORS.reset}`
    );
  },

  worker: (service, message) => {
    console.log(
      `${ANSI_COLORS.fgBlue}${ANSI_COLORS.bright}[WORKER] [${service}] [${getTimestamp()}] ⚙️  ${message}${ANSI_COLORS.reset}`
    );
  },

  success: (service, message) => {
    console.log(
      `${ANSI_COLORS.fgGreen}[SUCCESS] [${service}] [${getTimestamp()}] ✅ ${message}${ANSI_COLORS.reset}`
    );
  },

  warning: (service, message) => {
    console.log(
      `${ANSI_COLORS.fgYellow}${ANSI_COLORS.bright}[WARNING] [${service}] [${getTimestamp()}] ⚠️  ${message}${ANSI_COLORS.reset}`
    );
  },

  error: (service, message, error = null) => {
    console.error(
      `${ANSI_COLORS.fgRed}${ANSI_COLORS.bright}[ERROR] [${service}] [${getTimestamp()}] ❌ ${message}${ANSI_COLORS.reset}`
    );
    if (error && error.stack) {
      console.error(`${ANSI_COLORS.fgRed}${ANSI_COLORS.dim}${error.stack}${ANSI_COLORS.reset}`);
    } else if (error) {
      console.error(`${ANSI_COLORS.fgRed}${ANSI_COLORS.dim}${error}${ANSI_COLORS.reset}`);
    }
  },

  retry: (service, attempt, maxAttempts, message) => {
    console.log(
      `${ANSI_COLORS.fgYellow}[RETRY] [${service}] [${getTimestamp()}] 🔄 (Attempt ${attempt}/${maxAttempts}) ${message}${ANSI_COLORS.reset}`
    );
  },

  dlq: (service, message) => {
    console.log(
      `${ANSI_COLORS.fgMagenta}${ANSI_COLORS.bright}[DLQ-ROUTED] [${service}] [${getTimestamp()}] ☠️  ${message}${ANSI_COLORS.reset}`
    );
  }
};

module.exports = logger;
