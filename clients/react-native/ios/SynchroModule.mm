#import <React/RCTBridgeModule.h>
#import <React/RCTEventEmitter.h>

#ifdef RCT_NEW_ARCH_ENABLED
#import <SynchroModuleSpec/SynchroModuleSpec.h>
#endif

// Auto-generated Swift bridging header
#if __has_include("SynchroReactNative-Swift.h")
#import "SynchroReactNative-Swift.h"
#else
#import <SynchroReactNative/SynchroReactNative-Swift.h>
#endif

#ifdef RCT_NEW_ARCH_ENABLED

// ──────────────────────────────────────────────────────────────
// New Architecture: TurboModule conforming to Codegen spec
// ──────────────────────────────────────────────────────────────

@interface SynchroModule : NativeSynchroSpecBase <NativeSynchroSpec, SynchroEventEmitting>
@property (nonatomic, strong) SynchroModuleImpl *impl;
@end

@implementation SynchroModule

+ (NSString *)moduleName {
    return @"SynchroModule";
}

- (instancetype)init {
    self = [super init];
    if (self) {
        _impl = [[SynchroModuleImpl alloc] init];
        _impl.eventDelegate = self;
    }
    return self;
}

+ (BOOL)requiresMainQueueSetup {
    return NO;
}

- (std::shared_ptr<facebook::react::TurboModule>)getTurboModule:(const facebook::react::ObjCTurboModule::InitParams &)params {
    return std::make_shared<facebook::react::NativeSynchroSpecJSI>(params);
}

// MARK: - SynchroEventEmitting (event delegation from Swift impl)

- (void)emitEvent:(NSString *)name body:(NSDictionary *)body {
    if ([name isEqualToString:@"onStatusChange"]) {
        [self emitOnStatusChange:body];
    } else if ([name isEqualToString:@"onSyncEvent"]) {
        [self emitOnSyncEvent:body];
    } else if ([name isEqualToString:@"onConflict"]) {
        [self emitOnConflict:body];
    } else if ([name isEqualToString:@"onAuthRequest"]) {
        [self emitOnAuthRequest:body];
    } else if ([name isEqualToString:@"onChange"]) {
        [self emitOnChange:body];
    } else if ([name isEqualToString:@"onQueryResult"]) {
        [self emitOnQueryResult:body];
    }
}

// MARK: - NativeSynchroSpec protocol methods

- (void)initialize:(JS::NativeSynchro::SpecInitializeConfig &)config
           resolve:(RCTPromiseResolveBlock)resolve
            reject:(RCTPromiseRejectBlock)reject {
    NSMutableDictionary *configDict = [@{
        @"dbPath": config.dbPath(),
        @"serverURL": config.serverURL(),
        @"clientID": config.clientID(),
        @"platform": config.platform(),
        @"appVersion": config.appVersion(),
        @"syncInterval": @(config.syncInterval()),
        @"pushDebounce": @(config.pushDebounce()),
        @"maxRetryAttempts": @(config.maxRetryAttempts()),
        @"pullPageSize": @(config.pullPageSize()),
        @"pushBatchSize": @(config.pushBatchSize()),
        @"transportObservationCapacity": @(config.transportObservationCapacity()),
        @"requireNewDatabase": @(config.requireNewDatabase()),
    } mutableCopy];
    NSString *seedPath = config.seedDatabasePath();
    if (seedPath) {
        configDict[@"seedDatabasePath"] = seedPath;
    }
    [self.impl initialize:configDict resolve:resolve reject:reject];
}

- (void)close:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject {
    [self.impl close:resolve reject:reject];
}

- (void)getPath:(RCTPromiseResolveBlock)resolve
         reject:(RCTPromiseRejectBlock)reject {
    [self.impl getPath:resolve reject:reject];
}

- (void)query:(NSString *)sql
       params:(NSArray *)params
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject {
    [self.impl query:sql params:params resolve:resolve reject:reject];
}

- (void)queryOne:(NSString *)sql
          params:(NSArray *)params
         resolve:(RCTPromiseResolveBlock)resolve
          reject:(RCTPromiseRejectBlock)reject {
    [self.impl queryOne:sql params:params resolve:resolve reject:reject];
}

- (void)execute:(NSString *)sql
         params:(NSArray *)params
        resolve:(RCTPromiseResolveBlock)resolve
         reject:(RCTPromiseRejectBlock)reject {
    [self.impl execute:sql params:params resolve:resolve reject:reject];
}

- (void)executeAuthoredWrite:(NSString *)tableName
                    operation:(NSString *)operation
                  columnNames:(NSArray<NSString *> *)columnNames
                          sql:(NSString *)sql
                       values:(NSArray *)values
                      resolve:(RCTPromiseResolveBlock)resolve
                       reject:(RCTPromiseRejectBlock)reject {
    [self.impl executeAuthoredWrite:tableName operation:operation columnNames:columnNames sql:sql values:values resolve:resolve reject:reject];
}

- (void)executeBatch:(NSArray *)statements
	             resolve:(RCTPromiseResolveBlock)resolve
	              reject:(RCTPromiseRejectBlock)reject {
    [self.impl executeBatch:statements resolve:resolve reject:reject];
}

- (void)beginWriteTransaction:(RCTPromiseResolveBlock)resolve
                       reject:(RCTPromiseRejectBlock)reject {
    [self.impl beginWriteTransaction:resolve reject:reject];
}

- (void)beginAtomicWriteTransaction:(RCTPromiseResolveBlock)resolve
                             reject:(RCTPromiseRejectBlock)reject {
    [self.impl beginAtomicWriteTransaction:resolve reject:reject];
}

- (void)beginReadTransaction:(RCTPromiseResolveBlock)resolve
                      reject:(RCTPromiseRejectBlock)reject {
    [self.impl beginReadTransaction:resolve reject:reject];
}

- (void)txQuery:(NSString *)txID
            sql:(NSString *)sql
         params:(NSArray *)params
        resolve:(RCTPromiseResolveBlock)resolve
         reject:(RCTPromiseRejectBlock)reject {
    [self.impl txQuery:txID sql:sql params:params resolve:resolve reject:reject];
}

- (void)txQueryOne:(NSString *)txID
               sql:(NSString *)sql
            params:(NSArray *)params
           resolve:(RCTPromiseResolveBlock)resolve
            reject:(RCTPromiseRejectBlock)reject {
    [self.impl txQueryOne:txID sql:sql params:params resolve:resolve reject:reject];
}

- (void)txExecute:(NSString *)txID
              sql:(NSString *)sql
           params:(NSArray *)params
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject {
    [self.impl txExecute:txID sql:sql params:params resolve:resolve reject:reject];
}

- (void)commitTransaction:(NSString *)txID
                  resolve:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject {
    [self.impl commitTransaction:txID resolve:resolve reject:reject];
}

- (void)rollbackTransaction:(NSString *)txID
                    resolve:(RCTPromiseResolveBlock)resolve
                     reject:(RCTPromiseRejectBlock)reject {
    [self.impl rollbackTransaction:txID resolve:resolve reject:reject];
}

- (void)createTable:(NSString *)name
        columnsJson:(NSString *)columnsJson
        optionsJson:(NSString *)optionsJson
            resolve:(RCTPromiseResolveBlock)resolve
             reject:(RCTPromiseRejectBlock)reject {
    [self.impl createTable:name columnsJson:columnsJson optionsJson:optionsJson resolve:resolve reject:reject];
}

- (void)alterTable:(NSString *)name
       columnsJson:(NSString *)columnsJson
           resolve:(RCTPromiseResolveBlock)resolve
            reject:(RCTPromiseRejectBlock)reject {
    [self.impl alterTable:name columnsJson:columnsJson resolve:resolve reject:reject];
}

- (void)createIndex:(NSString *)table
            columns:(NSArray *)columns
             unique:(BOOL)unique
            resolve:(RCTPromiseResolveBlock)resolve
             reject:(RCTPromiseRejectBlock)reject {
    [self.impl createIndex:table columns:columns unique:unique resolve:resolve reject:reject];
}

- (void)addChangeObserver:(NSString *)observerID
                   tables:(NSArray *)tables
                  resolve:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject {
    [self.impl addChangeObserver:observerID tables:tables resolve:resolve reject:reject];
}

- (void)addQueryObserver:(NSString *)observerID
                     sql:(NSString *)sql
                  params:(NSArray *)params
                  tables:(NSArray *)tables
                 resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject {
    [self.impl addQueryObserver:observerID sql:sql params:params tables:tables resolve:resolve reject:reject];
}

- (void)removeObserver:(NSString *)observerID
               resolve:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject {
    [self.impl removeObserver:observerID resolve:resolve reject:reject];
}

- (void)start:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject {
    [self.impl start:resolve reject:reject];
}

- (void)stop:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject {
    [self.impl stop:resolve reject:reject];
}

- (void)enterBackground:(RCTPromiseResolveBlock)resolve
                 reject:(RCTPromiseRejectBlock)reject {
    [self.impl enterBackground:resolve reject:reject];
}

- (void)enterForeground:(RCTPromiseResolveBlock)resolve
                 reject:(RCTPromiseRejectBlock)reject {
    [self.impl enterForeground:resolve reject:reject];
}

- (void)retryAfterError:(RCTPromiseResolveBlock)resolve
                 reject:(RCTPromiseRejectBlock)reject {
    [self.impl retryAfterError:resolve reject:reject];
}

- (void)resetSchemaAndStart:(RCTPromiseResolveBlock)resolve
                     reject:(RCTPromiseRejectBlock)reject {
    [self.impl resetSchemaAndStart:resolve reject:reject];
}

- (void)syncNow:(RCTPromiseResolveBlock)resolve
          reject:(RCTPromiseRejectBlock)reject {
    [self.impl syncNow:resolve reject:reject];
}

- (void)pendingChangeCount:(RCTPromiseResolveBlock)resolve
                    reject:(RCTPromiseRejectBlock)reject {
    [self.impl pendingChangeCount:resolve reject:reject];
}

- (void)getSyncStatus:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject {
    [self.impl getSyncStatus:resolve reject:reject];
}

- (void)inspectPendingMutations:(RCTPromiseResolveBlock)resolve
                         reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectPendingMutations:resolve reject:reject];
}

- (void)inspectRetainedMutations:(RCTPromiseResolveBlock)resolve
                          reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectRetainedMutations:resolve reject:reject];
}

- (void)inspectRetainedMutationRecords:(RCTPromiseResolveBlock)resolve
                                reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectRetainedMutationRecords:resolve reject:reject];
}

- (void)inspectRejectedMutations:(RCTPromiseResolveBlock)resolve
                          reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectRejectedMutations:resolve reject:reject];
}

- (void)inspectRejectedMutationRecords:(RCTPromiseResolveBlock)resolve
                                reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectRejectedMutationRecords:resolve reject:reject];
}

- (void)inspectClientStateSnapshot:(NSArray *)rowStatements
                           resolve:(RCTPromiseResolveBlock)resolve
                            reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectClientStateSnapshot:rowStatements resolve:resolve reject:reject];
}

- (void)inspectDurableState:(NSString *)tableName
                       recordID:(NSString *)recordID
                        resolve:(RCTPromiseResolveBlock)resolve
                         reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectDurableState:tableName recordID:recordID resolve:resolve reject:reject];
}

- (void)inspectTransportObservations:(RCTPromiseResolveBlock)resolve
                              reject:(RCTPromiseRejectBlock)reject {
    [self.impl inspectTransportObservations:resolve reject:reject];
}

- (void)armTransportPause:(NSString *)operationClass
                   resolve:(RCTPromiseResolveBlock)resolve
                    reject:(RCTPromiseRejectBlock)reject {
    [self.impl armTransportPause:operationClass resolve:resolve reject:reject];
}

- (void)awaitTransportPause:(NSString *)operationClass
                  timeoutMs:(double)timeoutMs
                    resolve:(RCTPromiseResolveBlock)resolve
                     reject:(RCTPromiseRejectBlock)reject {
    [self.impl awaitTransportPause:operationClass timeoutMs:timeoutMs resolve:resolve reject:reject];
}

- (void)resumeTransportPause:(RCTPromiseResolveBlock)resolve
                       reject:(RCTPromiseRejectBlock)reject {
    [self.impl resumeTransportPause:resolve reject:reject];
}

- (void)getProcessIdentity:(RCTPromiseResolveBlock)resolve
                     reject:(RCTPromiseRejectBlock)reject {
    [self.impl getProcessIdentity:resolve reject:reject];
}

- (void)clearRejectedMutations:(RCTPromiseResolveBlock)resolve
                        reject:(RCTPromiseRejectBlock)reject {
    [self.impl clearRejectedMutations:resolve reject:reject];
}

- (void)discardBlockedMutations:(NSArray *)expectedMutationIDs
                        resolve:(RCTPromiseResolveBlock)resolve
                         reject:(RCTPromiseRejectBlock)reject {
    [self.impl discardBlockedMutations:expectedMutationIDs resolve:resolve reject:reject];
}

- (void)resolveAuthRequest:(NSString *)requestID
                     token:(NSString *)token {
    [self.impl resolveAuthRequest:requestID token:token];
}

- (void)rejectAuthRequest:(NSString *)requestID
                    error:(NSString *)error {
    [self.impl rejectAuthRequest:requestID error:error];
}

- (void)addListener:(NSString *)eventName {
    // No-op: event delivery handled by Codegen EventEmitter
}

- (void)removeListeners:(double)count {
    // No-op: event delivery handled by Codegen EventEmitter
}

@end

#else

// ──────────────────────────────────────────────────────────────
// Old Architecture fallback: RCT_EXTERN_MODULE bridge
// ──────────────────────────────────────────────────────────────

@interface RCT_EXTERN_MODULE(SynchroModule, RCTEventEmitter)

RCT_EXTERN_METHOD(initialize:(NSDictionary *)config
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(close:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(getPath:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(query:(NSString *)sql
                  params:(NSArray *)params
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(queryOne:(NSString *)sql
                  params:(NSArray *)params
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(execute:(NSString *)sql
                  params:(NSArray *)params
                 resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(executeAuthoredWrite:(NSString *)tableID
                  operation:(NSString *)operation
                  fieldIDs:(NSArray<NSString *> *)fieldIDs
                  sql:(NSString *)sql
                  values:(NSArray *)values
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(executeBatch:(NSArray *)statements
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(beginWriteTransaction:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(beginAtomicWriteTransaction:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(beginReadTransaction:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(txQuery:(NSString *)txID
                  sql:(NSString *)sql
                  params:(NSArray *)params
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(txQueryOne:(NSString *)txID
                  sql:(NSString *)sql
                  params:(NSArray *)params
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(txExecute:(NSString *)txID
                  sql:(NSString *)sql
                  params:(NSArray *)params
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(commitTransaction:(NSString *)txID
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(rollbackTransaction:(NSString *)txID
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(createTable:(NSString *)name
                  columnsJson:(NSString *)columnsJson
                  optionsJson:(NSString *)optionsJson
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(alterTable:(NSString *)name
                  columnsJson:(NSString *)columnsJson
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(createIndex:(NSString *)table
                  columns:(NSArray<NSString *> *)columns
                  unique:(BOOL)unique
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(addChangeObserver:(NSString *)observerID
                  tables:(NSArray<NSString *> *)tables
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(addQueryObserver:(NSString *)observerID
                  sql:(NSString *)sql
                  params:(NSArray *)params
                  tables:(NSArray<NSString *> *)tables
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(removeObserver:(NSString *)observerID
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(start:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(stop:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(enterBackground:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(enterForeground:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(retryAfterError:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(resetSchemaAndStart:(RCTPromiseResolveBlock)resolve
                   reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(syncNow:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(pendingChangeCount:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(getSyncStatus:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectPendingMutations:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectRetainedMutations:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectRetainedMutationRecords:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectRejectedMutations:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectRejectedMutationRecords:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectClientStateSnapshot:(NSArray *)rowStatements
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectDurableState:(NSString *)tableName
                  recordID:(NSString *)recordID
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(inspectTransportObservations:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(armTransportPause:(NSString *)operationClass
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(awaitTransportPause:(NSString *)operationClass
                  timeoutMs:(double)timeoutMs
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(resumeTransportPause:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(getProcessIdentity:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(clearRejectedMutations:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(discardBlockedMutations:(NSArray *)expectedMutationIDs
                  resolve:(RCTPromiseResolveBlock)resolve
                  reject:(RCTPromiseRejectBlock)reject)
RCT_EXTERN_METHOD(resolveAuthRequest:(NSString *)requestID
                  token:(NSString *)token)
RCT_EXTERN_METHOD(rejectAuthRequest:(NSString *)requestID
                  error:(NSString *)error)
@end

#endif
