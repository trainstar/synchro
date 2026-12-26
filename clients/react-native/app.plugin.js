'use strict';

const fs = require('fs');
const path = require('path');

const pkg = require('./package.json');

const BLOCK_START = '# @trainstar/synchro-react-native start';
const BLOCK_END = '# @trainstar/synchro-react-native end';
const DEFAULT_GRDB_TAG = 'v7.8.0';

function buildPodfileBlock(options = {}) {
  const version = options.synchroVersion || pkg.version;
  const grdbTag = options.grdbTag || DEFAULT_GRDB_TAG;
  const synchroLine = options.localSynchroPodPath
    ? `  pod 'Synchro', :path => '${options.localSynchroPodPath}'`
    : `  pod 'Synchro', :git => 'https://github.com/trainstar/synchro.git', :tag => 'v${version}'`;
  const grdbLine = `  pod 'GRDB.swift', :git => 'https://github.com/groue/GRDB.swift.git', :tag => '${grdbTag}'`;
  return `${BLOCK_START}\n${synchroLine}\n${grdbLine}\n${BLOCK_END}`;
}

function updatePodfileContents(contents, options = {}) {
  const block = buildPodfileBlock(options);
  const blockPattern = new RegExp(
    `${BLOCK_START.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}[\\s\\S]*?${BLOCK_END.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}`,
    'm'
  );
  if (blockPattern.test(contents)) {
    return contents.replace(blockPattern, block);
  }
  const anchor = /^[ \t]*.*(?:use_expo_modules!|use_native_modules!).*$/m;
  if (anchor.test(contents)) {
    return contents.replace(anchor, (match) => `${match}\n\n${block}`);
  }
  return `${contents.trimEnd()}\n\n${block}\n`;
}

function withSynchro(config, options = {}) {
  let withDangerousMod;
  try {
    ({ withDangerousMod } = require('@expo/config-plugins'));
  } catch (err) {
    throw new Error(
      '@trainstar/synchro-react-native Expo plugin requires @expo/config-plugins (available in Expo dev builds; Expo Go is not supported).'
    );
  }
  return withDangerousMod(config, [
    'ios',
    async (modConfig) => {
      const podfilePath = path.join(modConfig.modRequest.platformProjectRoot, 'Podfile');
      if (fs.existsSync(podfilePath)) {
        const current = fs.readFileSync(podfilePath, 'utf8');
        const next = updatePodfileContents(current, options);
        if (next !== current) {
          fs.writeFileSync(podfilePath, next, 'utf8');
        }
      }
      return modConfig;
    },
  ]);
}

withSynchro.updatePodfileContents = updatePodfileContents;
withSynchro.buildPodfileBlock = buildPodfileBlock;

module.exports = withSynchro;
