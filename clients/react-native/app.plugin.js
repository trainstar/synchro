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
  const startIndex = contents.indexOf(BLOCK_START);
  if (startIndex !== -1) {
    const endIndex = contents.indexOf(BLOCK_END, startIndex + BLOCK_START.length);
    if (endIndex !== -1) {
      return (
        contents.slice(0, startIndex) +
        block +
        contents.slice(endIndex + BLOCK_END.length)
      );
    }
  }
  const lines = contents.split('\n');
  const anchorIndex = lines.findIndex(
    (line) => line.includes('use_expo_modules!') || line.includes('use_native_modules!')
  );
  if (anchorIndex !== -1) {
    lines.splice(anchorIndex + 1, 0, '', block);
    return lines.join('\n');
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
