// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.catalog;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.lang.ref.SoftReference;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.LocationUtil;
import org.apache.impala.catalog.iceberg.GroupedContentFiles;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.Pair;
import org.apache.impala.fb.FbFileDesc;
import org.apache.impala.fb.FbFileMetadata;
import org.apache.impala.fb.FbIcebergDataFileFormat;
import org.apache.impala.fb.FbIcebergMetadata;
import org.apache.impala.thrift.THash128;
import org.apache.impala.thrift.THdfsFileDesc;
import org.apache.impala.thrift.TIcebergContentFileStore;
import org.apache.impala.thrift.TIcebergDeletionVector;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.util.Hash128;
import org.apache.impala.util.IcebergUtil;
import org.apache.impala.util.ListMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Helper class for storing Iceberg file descriptors. It stores data and delete files
 * separately, while also storing file descriptors belonging to earlier snapshots.
 * Shared between queries on the Coordinator side.
 */
public class IcebergContentFileStore {

  private final static Logger LOG = LoggerFactory.getLogger(
      IcebergContentFileStore.class);

  private static class EncodedFileDescriptor {
    public final byte[] fileDesc_;
    public final byte[] fileMetadata_;

    public EncodedFileDescriptor(byte[] fDesc, byte[] fMeta) {
      this.fileDesc_ = fDesc;
      this.fileMetadata_ = fMeta;
    }
  }

  protected static IcebergFileDescriptor decode(EncodedFileDescriptor encodedFd) {
    Preconditions.checkNotNull(encodedFd.fileDesc_);
    Preconditions.checkNotNull(encodedFd.fileMetadata_);

    return new IcebergFileDescriptor(
        FbFileDesc.getRootAsFbFileDesc(ByteBuffer.wrap(encodedFd.fileDesc_)),
        FbFileMetadata.getRootAsFbFileMetadata(ByteBuffer.wrap(encodedFd.fileMetadata_)));
  }

  // Function to convert from a FileDescriptor to an EncodedFileDescriptor.
  protected static EncodedFileDescriptor encode(IcebergFileDescriptor fd) {
    return new EncodedFileDescriptor(
        encodeFB(fd.getFbFileDescriptor()),
        encodeFB(fd.getFbFileMetadata()));
  }

  private static byte[] encodeFB(com.google.flatbuffers.Table fbObject) {
    if (fbObject == null) return null;

    ByteBuffer bb = fbObject.getByteBuffer();
    byte[] arr = bb.array();
    Preconditions.checkState(bb.arrayOffset() == 0 && bb.remaining() == arr.length);

    return arr;
  }

  // Auxiliary class for holding file descriptors in both a map and a list.
  private static class MapListContainer {
    // Key is the ContentFile path hash, value is FileDescriptor transformed from DataFile
    private final Map<Hash128, EncodedFileDescriptor> fileDescMap_ = new HashMap<>();
    private final List<EncodedFileDescriptor> fileDescList_ = new ArrayList<>();
    // Reverse map built lazily on first partial serialization and reused across pages.
    // Held via SoftReference so the JVM can reclaim it under memory pressure.
    private SoftReference<Map<EncodedFileDescriptor, Hash128>> reverseMap_;

    // Adds a file to the map. If this is a new entry, then add it to the list as well.
    // Return true if 'desc' was a new entry.
    public boolean add(Hash128 pathHash, EncodedFileDescriptor desc) {
      if (fileDescMap_.put(pathHash, desc) == null) {
        clearCachedObjects();
        fileDescList_.add(desc);
        return true;
      }
      return false;
    }

    public IcebergFileDescriptor get(Hash128 pathHash) {
      if (!fileDescMap_.containsKey(pathHash)) return null;
      return decode(fileDescMap_.get(pathHash));
    }

    // Returns the descriptor in its encoded form, without decoding it. Used when copying
    // entries into another store, where decoding only to re-encode would be wasted work.
    EncodedFileDescriptor getEncoded(Hash128 pathHash) {
      return fileDescMap_.get(pathHash);
    }

    public long getNumFiles() {
      return fileDescList_.size();
    }

    List<IcebergFileDescriptor> getList() {
      return Lists.transform(fileDescList_, fd -> IcebergContentFileStore.decode(fd));
    }

    // Clear cached objects that are derived from the map and list, to ensure they will be
    // rebuilt on next access with the most up-to-date data after mutations.
    void clearCachedObjects() {
      reverseMap_ = null;
    }

    // It's enough to only convert the map part to thrift.
    Map<THash128, THdfsFileDesc> toThrift() {
      Map<THash128, THdfsFileDesc> ret = new HashMap<>();
      for (Map.Entry<Hash128, EncodedFileDescriptor> entry : fileDescMap_.entrySet()) {
        ret.put(
            entry.getKey().toThrift(),
            decode(entry.getValue()).toThrift());
      }
      return ret;
    }

    /**
     * Convert a range of files to thrift for partial RPC response.
     *
     * @param startOffset Index to start from (0-based)
     * @param maxFiles Maximum files to include
     * @return Thrift map for the requested range
     */
    Map<THash128, THdfsFileDesc> toThriftPartial(long startOffset, long maxFiles) {
      if (startOffset >= fileDescList_.size()) return Collections.emptyMap();

      long endOffset = Math.min(startOffset + maxFiles, fileDescList_.size());

      // Fast path: if requesting the entire container, use toThrift() directly
      if (startOffset == 0 && endOffset == fileDescList_.size()) return toThrift();

      Map<EncodedFileDescriptor, Hash128> reverseMap =
          (reverseMap_ != null) ? reverseMap_.get() : null;
      if (reverseMap == null) {
        reverseMap = fileDescMap_.entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));
        reverseMap_ = new SoftReference<>(reverseMap);
      }

      Map<THash128, THdfsFileDesc> ret = new HashMap<>();
      for (int i = (int)startOffset; i < endOffset; i++) {
        EncodedFileDescriptor encodedFd = fileDescList_.get(i);
        Hash128 pathHash = reverseMap.get(encodedFd);
        Preconditions.checkNotNull(pathHash, "FileDescriptor in list but not in map");
        ret.put(pathHash.toThrift(), decode(encodedFd).toThrift());
      }
      return ret;
    }

    static MapListContainer fromThrift(Map<THash128, THdfsFileDesc> thriftMap,
        List<TNetworkAddress> networkAddresses, ListMap<TNetworkAddress> hostIndex) {
      MapListContainer ret = new MapListContainer();
      for (Map.Entry<THash128, THdfsFileDesc> entry : thriftMap.entrySet()) {
        IcebergFileDescriptor fd = IcebergFileDescriptor.fromThrift(entry.getValue());
        Preconditions.checkNotNull(fd);
        if (networkAddresses != null) {
          Preconditions.checkNotNull(hostIndex);
          fd = fd.cloneWithNewHostIndex(networkAddresses, hostIndex);
        }
        ret.add(Hash128.fromThrift(entry.getKey()), encode(fd));
      }
      return ret;
    }
  }

  /////////////////////////////////////////
  // BEGIN: immutable members
  // Note that mergeWithNewFiles() actually mutates these fields by adding new
  // files and updating the flags, but mergeWithNewFiles() is only used in catalogd while
  // cloneWithoutMutables is used in coordinators.

  // Separate map-list containers for the different content files.
  private MapListContainer dataFilesWithoutDeletes_ = new MapListContainer();
  private MapListContainer dataFilesWithDeletes_ = new MapListContainer();
  private MapListContainer positionDeleteFiles_ = new MapListContainer();
  private MapListContainer equalityDeleteFiles_ = new MapListContainer();
  private Map<Hash128, TIcebergDeletionVector> dataFileToDV_ = new HashMap<>();
  private Set<String> missingFiles_ = new HashSet<>();
  // Partitions with their corresponding ids that are used to refer to the partition info
  // from the IcebergFileDescriptors.
  private Map<ByteBuffer, Integer> partitionMap_;
  // Current partitions in the order of their corresponding ids. Initialized and used to
  // look up partitions only on the Frontend.
  private List<ByteBuffer> partitionList_ = null;

  // Flags to indicate file formats used in the table.
  private boolean hasAvro_ = false;
  private boolean hasOrc_ = false;
  private boolean hasParquet_ = false;

  // True if some data files are outside of the data location of the table, i.e. they
  // were imported, e.g. by ALTER TABLE CONVERT TO ICEBERG. The column metrics of such
  // files come from their file footers and can be wrong, see IMPALA-15639.
  private boolean hasImportedDataFiles_ = false;

  // END: immutable members
  /////////////////////////////////////////

  /////////////////////////////////////////
  // BEGIN: mutable members

  // Caches file descriptors loaded during time-travel queries.
  private final ConcurrentMap<Hash128, EncodedFileDescriptor> oldFileDescMap_ =
      new ConcurrentHashMap<>();
  // Caches the partitions of file descriptors loaded during time-travel queries.
  private final ConcurrentMap<ByteBuffer, Integer> oldPartitionMap_ =
      new ConcurrentHashMap<>();
  // Old partitions in order of their corresponding ids offseted by the number of current
  // partitions, e.g. first old partition in the list has the following id:
  // [number_of_current_partitions + 0] where 0 is the index.
  // Initialized and used to look up old partitions only on the Frontend.
  private List<ByteBuffer> oldPartitionList_ = null;

  // END: mutable members
  /////////////////////////////////////////

  public IcebergContentFileStore() {}

  public IcebergContentFileStore(
      Table iceApiTable, List<IcebergFileDescriptor> fileDescriptors,
      GroupedContentFiles icebergFiles, Map<ByteBuffer, Integer> partitions) {
    Preconditions.checkNotNull(iceApiTable);
    Preconditions.checkNotNull(fileDescriptors);
    Preconditions.checkNotNull(icebergFiles);
    Preconditions.checkNotNull(partitions);

    partitionMap_ = partitions;

    Map<String, IcebergFileDescriptor> fileDescMap = new HashMap<>();
    String apiTableLocation = iceApiTable.location();
    for (IcebergFileDescriptor fileDesc : fileDescriptors) {
      String absPathStr = fileDesc.getAbsolutePath(apiTableLocation);
      String pathStr = quickGetPath(absPathStr);
      fileDescMap.put(pathStr, fileDesc);
    }

    List<String> dataLocations = getDataLocations(iceApiTable);
    for (DataFile dataFile : icebergFiles.dataFilesWithoutDeletes) {
      storeFile(dataFile, fileDescMap, dataFilesWithoutDeletes_);
      updateHasImportedDataFiles(dataFile, dataLocations);
    }
    for (DataFile dataFile : icebergFiles.dataFilesWithDeletes) {
      storeFile(dataFile, fileDescMap, dataFilesWithDeletes_);
      updateHasImportedDataFiles(dataFile, dataLocations);
    }
    for (DeleteFile deleteFile : icebergFiles.positionDeleteFiles) {
      storeFile(deleteFile, fileDescMap, positionDeleteFiles_);
    }
    for (DeleteFile deleteFile : icebergFiles.equalityDeleteFiles) {
      storeFile(deleteFile, fileDescMap, equalityDeleteFiles_);
    }
    for (Map.Entry<Hash128, DeleteFile> entry : icebergFiles.dataFileToDV.entrySet()) {
      dataFileToDV_.put(entry.getKey(),
          IcebergUtil.createTIcebergDeletionVector(entry.getValue()));
    }
  }

  // Creates a new instance with shared immutable members but
  // new empty mutable ones.
  public IcebergContentFileStore cloneWithoutMutables() {
    IcebergContentFileStore ret = new IcebergContentFileStore();
    // Separate map-list containers for the different content files.
    ret.dataFilesWithoutDeletes_ = dataFilesWithoutDeletes_;
    ret.dataFilesWithDeletes_ = dataFilesWithDeletes_;
    ret.positionDeleteFiles_ = positionDeleteFiles_;
    ret.equalityDeleteFiles_ = equalityDeleteFiles_;
    ret.dataFileToDV_ = dataFileToDV_;
    ret.missingFiles_ = missingFiles_;
    ret.partitionMap_ = partitionMap_;
    ret.partitionList_ = partitionList_;
    ret.hasAvro_ = hasAvro_;
    ret.hasOrc_ = hasOrc_;
    ret.hasParquet_ = hasParquet_;
    ret.hasImportedDataFiles_ = hasImportedDataFiles_;
    return ret;
  }

  /**
   * Creates a store that holds exactly the files of 'icebergFiles', which must be a
   * subset of the files of 'this'. Used to restrict a scan to a selection of the table's
   * files, e.g. the partition(s) a partial OPTIMIZE rewrites.
   *
   * The descriptors are taken from 'this' in their encoded form, so only the selected
   * files are touched: unlike the loading constructor, this neither decodes the table's
   * descriptors nor builds a path map over all of them. The partitions and the file
   * format flags describe the table rather than the selection and are shared with 'this'.
   *
   * A file of 'icebergFiles' that 'this' has no descriptor for is recorded in
   * getMissingFiles(), exactly as during loading, so callers can keep checking
   * hasMissingFile().
   */
  public IcebergContentFileStore createScopedStore(GroupedContentFiles icebergFiles) {
    Preconditions.checkNotNull(icebergFiles);
    Preconditions.checkState(partitionMap_ != null,
        "Cannot create a scoped store from a store that has not been loaded");

    IcebergContentFileStore ret = new IcebergContentFileStore();
    // Immutable members that belong to the table, not to the selection.
    ret.partitionMap_ = partitionMap_;
    ret.partitionList_ = partitionList_;
    ret.hasAvro_ = hasAvro_;
    ret.hasOrc_ = hasOrc_;
    ret.hasParquet_ = hasParquet_;

    for (DataFile dataFile : icebergFiles.dataFilesWithoutDeletes) {
      ret.copyFileFrom(dataFile, getEncodedDataFd(dataFile),
          ret.dataFilesWithoutDeletes_);
    }
    for (DataFile dataFile : icebergFiles.dataFilesWithDeletes) {
      ret.copyFileFrom(dataFile, getEncodedDataFd(dataFile), ret.dataFilesWithDeletes_);
    }
    for (DeleteFile deleteFile : icebergFiles.positionDeleteFiles) {
      ret.copyFileFrom(deleteFile, getEncodedDeleteFd(deleteFile),
          ret.positionDeleteFiles_);
    }
    for (DeleteFile deleteFile : icebergFiles.equalityDeleteFiles) {
      ret.copyFileFrom(deleteFile, getEncodedDeleteFd(deleteFile),
          ret.equalityDeleteFiles_);
    }
    // Deletion vectors are built from the DeleteFile itself, with no descriptor lookup,
    // so there is nothing to copy and nothing that can go missing.
    for (Map.Entry<Hash128, DeleteFile> entry : icebergFiles.dataFileToDV.entrySet()) {
      ret.dataFileToDV_.put(entry.getKey(),
          IcebergUtil.createTIcebergDeletionVector(entry.getValue()));
    }
    return ret;
  }

  // Looks up a data file's encoded descriptor in either data file container, mirroring
  // getDataFileDescriptor().
  private EncodedFileDescriptor getEncodedDataFd(DataFile dataFile) {
    Hash128 pathHash = IcebergUtil.getFilePathHash(dataFile);
    EncodedFileDescriptor fd = dataFilesWithoutDeletes_.getEncoded(pathHash);
    return fd != null ? fd : dataFilesWithDeletes_.getEncoded(pathHash);
  }

  // Looks up a delete file's encoded descriptor in either delete file container,
  // mirroring getDeleteFileDescriptor().
  private EncodedFileDescriptor getEncodedDeleteFd(DeleteFile deleteFile) {
    Hash128 pathHash = IcebergUtil.getFilePathHash(deleteFile);
    EncodedFileDescriptor fd = positionDeleteFiles_.getEncoded(pathHash);
    return fd != null ? fd : equalityDeleteFiles_.getEncoded(pathHash);
  }

  private void copyFileFrom(ContentFile<?> contentFile, EncodedFileDescriptor fd,
      MapListContainer container) {
    if (fd == null) {
      missingFiles_.add(contentFile.location());
      return;
    }
    container.add(IcebergUtil.getFilePathHash(contentFile), fd);
  }

  /**
   * Merges the newly loaded files from 'newIcebergFiles' into this file store.
   * The file descriptors for the new files are taken from 'newFds'.
   * 'mergedPartitions' must be the complete partition map (existing + new) as returned
   * by IcebergFileMetadataLoader.getIcebergPartitions() when the loader was created
   * with the incremental constructor.
   *
   * This method is intended for append-only incremental reloads. The 'newIcebergFiles'
   * object is only referenced during this call and can be discarded by the caller
   * afterwards.
   */
  public void mergeWithNewFiles(
      GroupedContentFiles newIcebergFiles,
      List<IcebergFileDescriptor> newFds,
      Map<ByteBuffer, Integer> mergedPartitions,
      Table iceApiTable) {
    Preconditions.checkState(newIcebergFiles.dataFilesWithDeletes.isEmpty()
        && newIcebergFiles.positionDeleteFiles.isEmpty()
        && newIcebergFiles.equalityDeleteFiles.isEmpty()
        && newIcebergFiles.dataFileToDV.isEmpty(),
        "mergeWithNewFiles only supports append-only changes (dataFilesWithoutDeletes)");

    Map<String, IcebergFileDescriptor> newFdMap = new HashMap<>();
    String apiTableLocation = iceApiTable.location();
    for (IcebergFileDescriptor fd : newFds) {
      String absPathStr = fd.getAbsolutePath(apiTableLocation);
      String pathStr = quickGetPath(absPathStr);
      newFdMap.put(pathStr, fd);
    }

    List<String> dataLocations = getDataLocations(iceApiTable);
    for (DataFile dataFile : newIcebergFiles.dataFilesWithoutDeletes) {
      storeFile(dataFile, newFdMap, dataFilesWithoutDeletes_);
      updateHasImportedDataFiles(dataFile, dataLocations);
    }
    partitionMap_ = mergedPartitions;
  }

  private void storeFile(ContentFile<?> contentFile,
      Map<String, IcebergFileDescriptor> fileDescMap, MapListContainer container) {
    Pair<Hash128, EncodedFileDescriptor> pathHashAndFd =
        getPathHashAndFd(contentFile, fileDescMap);
    if (pathHashAndFd.second != null) {
      container.add(pathHashAndFd.first, pathHashAndFd.second);
    } else {
      missingFiles_.add(contentFile.location());
    }
  }

  /**
   * Returns the paths, without scheme and authority, of the locations where Iceberg
   * writes the data files of 'iceApiTable', see LocationProviders in Iceberg:
   * '<table location>/data', where Impala always writes them, and 'write.data.path' or
   * the deprecated 'write.object-storage.path' and 'write.folder-storage.path' if set.
   * The object storage layout only adds a hash below these locations. Data files of a
   * custom location provider can be anywhere, so they may be treated as imported.
   */
  @SuppressWarnings("deprecation")
  private static List<String> getDataLocations(Table iceApiTable) {
    List<String> ret = new ArrayList<>();
    ret.add(quickGetPath(LocationUtil.stripTrailingSlash(iceApiTable.location())) +
        "/data/");
    Map<String, String> props = iceApiTable.properties();
    for (String prop : new String[] {TableProperties.WRITE_DATA_LOCATION,
        TableProperties.OBJECT_STORE_PATH,
        TableProperties.WRITE_FOLDER_STORAGE_LOCATION}) {
      String location = props.get(prop);
      if (location == null) continue;
      String path = quickGetPath(LocationUtil.stripTrailingSlash(location));
      // Without its bucket or container, the root of an object store would match any
      // data file.
      if (!path.isEmpty()) ret.add(path + "/");
    }
    return ret;
  }

  private void updateHasImportedDataFiles(DataFile dataFile,
      List<String> dataLocations) {
    if (hasImportedDataFiles_) return;
    // Compare the paths without scheme and authority, because the locations are not
    // always fully qualified.
    String path = quickGetPath(dataFile.location());
    for (String dataLocation : dataLocations) {
      if (path.startsWith(dataLocation)) return;
    }
    hasImportedDataFiles_ = true;
  }

  // This is only invoked during time travel, when we are querying a snapshot that has
  // data files which have been removed since.
  public void addOldFileDescriptor(Hash128 pathHash, IcebergFileDescriptor desc) {
    oldFileDescMap_.put(pathHash, encode(desc));
  }

  // This is only invoked during time travel, when we are querying a snapshot that has
  // partitions which have been removed since.
  public void addOldPartition(ByteBuffer partition, Integer id) {
    Preconditions.checkState(partition.position() == 0);
    oldPartitionMap_.put(partition, id);
  }

  public IcebergFileDescriptor getDataFileDescriptor(Hash128 pathHash) {
    IcebergFileDescriptor desc = dataFilesWithoutDeletes_.get(pathHash);
    if (desc != null) return desc;
    return dataFilesWithDeletes_.get(pathHash);
  }

  /**
   * Looks up a data file descriptor by its 128-bit path hash (low/high halves).
   * Throws ImpalaRuntimeException if no matching entry is found.
   */
  public IcebergFileDescriptor getDataFileDescriptorOrThrow(long hash128Low,
      long hash128High)
      throws ImpalaRuntimeException {
    Hash128 pathHash = new Hash128(hash128High, hash128Low);
    IcebergFileDescriptor desc = getDataFileDescriptor(pathHash);
    if (desc == null) {
      throw new ImpalaRuntimeException(
          String.format("Could not find data file for deletion vector with hash: %s",
              pathHash));
    }
    return desc;
  }

  public IcebergFileDescriptor getDeleteFileDescriptor(Hash128 pathHash) {
    IcebergFileDescriptor ret = positionDeleteFiles_.get(pathHash);
    if (ret != null) return ret;
    return equalityDeleteFiles_.get(pathHash);
  }

  public IcebergFileDescriptor getOldFileDescriptor(Hash128 pathHash) {
    if (!oldFileDescMap_.containsKey(pathHash)) return null;
    return decode(oldFileDescMap_.get(pathHash));
  }

  public Integer getOldPartition(ByteBuffer partition) {
    return oldPartitionMap_.get(partition);
  }

  public int getOldPartitionsSize() {
    return oldPartitionMap_.size();
  }

  public int getNumPartitions() {
    return partitionMap_.size();
  }

  public Map<ByteBuffer, Integer> getPartitionMap() {
    return partitionMap_;
  }

  public List<ByteBuffer> getPartitionList() {
    if (partitionList_ == null || partitionList_.size() < partitionMap_.size()) {
      partitionList_ = convertPartitionMapToList(partitionMap_, 0);
    }
    return partitionList_;
  }

  public synchronized List<ByteBuffer> getOldPartitionList() {
    //check size for freshness
    if (oldPartitionList_ == null
        || oldPartitionList_.size() != oldPartitionMap_.size()) {
      // Old partition ids are offseted by the number of current partitions.
      oldPartitionList_ = convertPartitionMapToList(oldPartitionMap_, getNumPartitions());
    }
    return oldPartitionList_;
  }

  public ByteBuffer getPartitionById(int id) {
    // The old partitions are only loaded in the Coordinator in case of time travel.
    // Their ids are greater than (offseted by) the ids of the current partitions.
    if (id >= getNumPartitions()) {
      return getOldPartitionList().get(id - getNumPartitions());
    }
    return getPartitionList().get(id);
  }

  public List<IcebergFileDescriptor> getDataFilesWithoutDeletes() {
    return dataFilesWithoutDeletes_.getList();
  }

  public List<IcebergFileDescriptor> getDataFilesWithDeletes() {
    return dataFilesWithDeletes_.getList();
  }

  public List<IcebergFileDescriptor> getPositionDeleteFiles() {
    return positionDeleteFiles_.getList();
  }

  public List<IcebergFileDescriptor> getEqualityDeleteFiles() {
    return equalityDeleteFiles_.getList();
  }

  public boolean hasDeletes() {
    return !positionDeleteFiles_.fileDescList_.isEmpty()
        || !equalityDeleteFiles_.fileDescList_.isEmpty()
        || !dataFileToDV_.isEmpty();
  }

  public boolean hasMissingFile() {
    return !missingFiles_.isEmpty();
  }

  public Set<String> getMissingFiles() {
    return missingFiles_;
  }

  public Map<Hash128, TIcebergDeletionVector> getDataFileToDV() {
    return dataFileToDV_;
  }

  public long getNumFiles() {
    return dataFilesWithoutDeletes_.getNumFiles() +
           dataFilesWithDeletes_.getNumFiles() +
           positionDeleteFiles_.getNumFiles() +
           equalityDeleteFiles_.getNumFiles();
  }

  public Iterable<IcebergFileDescriptor> getAllFiles() {
    return Iterables.concat(
        dataFilesWithoutDeletes_.getList(),
        dataFilesWithDeletes_.getList(),
        positionDeleteFiles_.getList(),
        equalityDeleteFiles_.getList());
  }

  public Iterable<IcebergFileDescriptor> getAllDataFiles() {
    return Iterables.concat(
        dataFilesWithoutDeletes_.getList(),
        dataFilesWithDeletes_.getList());
  }

  public Iterable<IcebergFileDescriptor> getAllDeleteFiles() {
    return Iterables.concat(
        positionDeleteFiles_.getList(),
        equalityDeleteFiles_.getList());
  }

  public boolean hasAvro() { return hasAvro_; }
  public boolean hasOrc() { return hasOrc_; }
  public boolean hasParquet() { return hasParquet_; }
  public boolean hasImportedDataFiles() { return hasImportedDataFiles_; }

  private void updateFileFormats(FbIcebergMetadata icebergMetadata) {
    Preconditions.checkNotNull(icebergMetadata);

    byte fileFormat = icebergMetadata.fileFormat();
    if (fileFormat == FbIcebergDataFileFormat.PARQUET) {
      hasParquet_ = true;
    } else if (fileFormat == FbIcebergDataFileFormat.ORC) {
      hasOrc_ = true;
    } else if (fileFormat == FbIcebergDataFileFormat.AVRO) {
      hasAvro_ = true;
    }
  }

  private Pair<Hash128, EncodedFileDescriptor> getPathHashAndFd(
      ContentFile<?> contentFile, Map<String, IcebergFileDescriptor> fileDescMap) {
    return new Pair<>(
        IcebergUtil.getFilePathHash(contentFile),
        getIcebergFd(fileDescMap, contentFile));
  }

  private static String quickGetPath(String uri) {
    int pos1 = uri.indexOf('/');
    int pos2 = uri.indexOf('/', pos1 + 1);
    if (pos2 != pos1 + 1) {
      // A scheme can be present without an authority, e.g. hdfs:/warehouse/file.
      // Strip it as well, while keeping scheme-less paths unchanged.
      return pos1 > 0 && uri.charAt(pos1 - 1) == ':' ? uri.substring(pos1) : uri;
    }
    int pos3 = uri.indexOf('/', pos2 + 1);

    if (pos3 != -1) {
        // Return everything starting from the 3rd slash.
        return uri.substring(pos3);
    }
    if (LOG.isTraceEnabled()) {
      LOG.trace("quickGetPath couldn't parse uri, falling back to slow path: {}", uri);
    }
    // Something is off, use slow path.
    return new Path(uri).toUri().getPath();
  }

  private EncodedFileDescriptor getIcebergFd(
      Map<String, IcebergFileDescriptor> fileDescMap,
      ContentFile<?> contentFile) {
    String pathStr = quickGetPath(contentFile.location());
    IcebergFileDescriptor fileDesc = fileDescMap.get(pathStr);

    if (fileDesc == null) return null;

    FbFileMetadata fileMetadata = fileDesc.getFbFileMetadata();
    Preconditions.checkState(fileMetadata != null);
    FbIcebergMetadata icebergMetadata = fileMetadata.icebergMetadata();
    Preconditions.checkState(icebergMetadata != null);

    updateFileFormats(icebergMetadata);

    return new EncodedFileDescriptor(
        encodeFB(fileDesc.getFbFileDescriptor()),
        encodeFB(icebergMetadata));
  }

  public TIcebergContentFileStore toThrift() {
    TIcebergContentFileStore ret = new TIcebergContentFileStore();
    Map<THash128, THdfsFileDesc> m;
    m = dataFilesWithoutDeletes_.toThrift();
    if (!m.isEmpty()) ret.setPath_hash_to_data_file_without_deletes(m);
    m = dataFilesWithDeletes_.toThrift();
    if (!m.isEmpty()) ret.setPath_hash_to_data_file_with_deletes(m);
    m = positionDeleteFiles_.toThrift();
    if (!m.isEmpty()) ret.setPath_hash_to_position_delete_file(m);
    m = equalityDeleteFiles_.toThrift();
    if (!m.isEmpty()) ret.setPath_hash_to_equality_delete_file(m);
    ret.setHas_avro(hasAvro_);
    ret.setHas_orc(hasOrc_);
    ret.setHas_parquet(hasParquet_);
    ret.setHas_imported_data_files(hasImportedDataFiles_);
    ret.setMissing_files(new ArrayList<>(missingFiles_));
    ret.setPartitions(convertPartitionMapToList(partitionMap_, 0));
    Map<THash128, TIcebergDeletionVector> tdeletion_vectors = new HashMap<>();
    for (Map.Entry<Hash128, TIcebergDeletionVector> entry : dataFileToDV_.entrySet()) {
      tdeletion_vectors.put(entry.getKey().toThrift(), entry.getValue());
    }
    ret.setData_path_hash_to_dv(tdeletion_vectors);
    return ret;
  }

  /**
   * Helper class to track state during partial serialization
   */
  private static class PartialSerializationState {
    long currentOffset = 0;
    long filesCollected = 0;
  }

  /**
   * Process a single container for partial serialization
   */
  private void processContainerPartial(
      MapListContainer container,
      long startOffset,
      long maxFiles,
      PartialSerializationState state,
      java.util.function.Consumer<Map<THash128, THdfsFileDesc>> setter) {
    long containerSize = container.getNumFiles();
    if (startOffset < state.currentOffset + containerSize &&
        state.filesCollected < maxFiles) {
      long localOffset = Math.max(0, startOffset - state.currentOffset);
      Map<THash128, THdfsFileDesc> result =
          container.toThriftPartial(localOffset, maxFiles - state.filesCollected);
      if (!result.isEmpty()) {
        setter.accept(result);
        state.filesCollected += result.size();
      }
    }
    state.currentOffset += containerSize;
  }

  /**
   * Convert to thrift representation with file range limiting for partial RPC.
   * Files are paginated across all four file type collections.
   *
   * @param startOffset Global offset to start from (across all file types)
   * @param maxFiles Maximum files to include in response
   * @return Partial TIcebergContentFileStore with subset of files
   */
  public TIcebergContentFileStore toThriftPartial(long startOffset, long maxFiles) {
    TIcebergContentFileStore ret = new TIcebergContentFileStore();
    PartialSerializationState state = new PartialSerializationState();

    processContainerPartial(dataFilesWithoutDeletes_, startOffset, maxFiles, state,
        ret::setPath_hash_to_data_file_without_deletes);
    processContainerPartial(dataFilesWithDeletes_, startOffset, maxFiles, state,
        ret::setPath_hash_to_data_file_with_deletes);
    processContainerPartial(positionDeleteFiles_, startOffset, maxFiles, state,
        ret::setPath_hash_to_position_delete_file);
    processContainerPartial(equalityDeleteFiles_, startOffset, maxFiles, state,
        ret::setPath_hash_to_equality_delete_file);

    // Only include metadata in first request to reduce response size
    if (startOffset == 0) {
      ret.setHas_avro(hasAvro_);
      ret.setHas_orc(hasOrc_);
      ret.setHas_parquet(hasParquet_);
      ret.setHas_imported_data_files(hasImportedDataFiles_);
      ret.setMissing_files(new ArrayList<>(missingFiles_));
      ret.setPartitions(convertPartitionMapToList(partitionMap_, 0));
      Map<THash128, TIcebergDeletionVector> tdeletion_vectors = new HashMap<>();
      for (Map.Entry<Hash128, TIcebergDeletionVector> entry : dataFileToDV_.entrySet()) {
        tdeletion_vectors.put(entry.getKey().toThrift(), entry.getValue());
      }
      ret.setData_path_hash_to_dv(tdeletion_vectors);
    }

    return ret;
  }

  public static IcebergContentFileStore fromThrift(TIcebergContentFileStore tFileStore,
      List<TNetworkAddress> networkAddresses,
      ListMap<TNetworkAddress> hostIndex) {
    IcebergContentFileStore ret = new IcebergContentFileStore();
    if (tFileStore.isSetPath_hash_to_data_file_without_deletes()) {
      ret.dataFilesWithoutDeletes_ = MapListContainer.fromThrift(
          tFileStore.getPath_hash_to_data_file_without_deletes(),
          networkAddresses, hostIndex);
    }
    if (tFileStore.isSetPath_hash_to_data_file_with_deletes()) {
      ret.dataFilesWithDeletes_ = MapListContainer.fromThrift(
          tFileStore.getPath_hash_to_data_file_with_deletes(),
          networkAddresses, hostIndex);
    }
    if (tFileStore.isSetPath_hash_to_position_delete_file()) {
      ret.positionDeleteFiles_ = MapListContainer.fromThrift(
          tFileStore.getPath_hash_to_position_delete_file(),
          networkAddresses, hostIndex);
    }
    if (tFileStore.isSetPath_hash_to_equality_delete_file()) {
      ret.equalityDeleteFiles_ = MapListContainer.fromThrift(
          tFileStore.getPath_hash_to_equality_delete_file(),
          networkAddresses, hostIndex);
    }
    if (tFileStore.isSetData_path_hash_to_dv()) {
      for (Map.Entry<THash128, TIcebergDeletionVector> entry :
          tFileStore.getData_path_hash_to_dv().entrySet()) {
        ret.dataFileToDV_.put(Hash128.fromThrift(entry.getKey()), entry.getValue());
      }
    }
    ret.hasAvro_ = tFileStore.isSetHas_avro() ? tFileStore.isHas_avro() : false;
    ret.hasOrc_ = tFileStore.isSetHas_orc() ? tFileStore.isHas_orc() : false;
    ret.hasParquet_ = tFileStore.isSetHas_parquet() ? tFileStore.isHas_parquet() : false;
    ret.hasImportedDataFiles_ = tFileStore.isSetHas_imported_data_files() ?
        tFileStore.isHas_imported_data_files() : false;
    ret.missingFiles_ = tFileStore.isSetMissing_files() ?
        new HashSet<>(tFileStore.getMissing_files()) : Collections.emptySet();
    // Call copyBinary to avoid referencing the whole transport buffer in ByteBuffers.
    ret.partitionList_ = tFileStore.isSetPartitions() ?
        tFileStore.getPartitions().stream()
            .map(org.apache.thrift.TBaseHelper::copyBinary)
            .collect(Collectors.toList())
        : new ArrayList<>();
    ret.partitionMap_ = convertPartitionListToMap(ret.partitionList_);
    return ret;
  }

  @VisibleForTesting
  static List<ByteBuffer> convertPartitionMapToList(
      Map<ByteBuffer, Integer> partitionMap, int offset) {
    List<ByteBuffer> partitionList = new ArrayList<>(partitionMap.size());
    for (int i = 0; i < partitionMap.size(); i++) {
      partitionList.add(null);
    }
    for (Map.Entry<ByteBuffer, Integer> partition : partitionMap.entrySet()) {
      partitionList.set(partition.getValue() - offset, partition.getKey());
    }
    return partitionList;
  }

  private static ImmutableMap<ByteBuffer, Integer> convertPartitionListToMap(
      List<ByteBuffer> partitionList) {
    Preconditions.checkState(partitionList != null);
    ImmutableMap.Builder<ByteBuffer, Integer> builder = ImmutableMap.builder();
    for (int i = 0; i < partitionList.size(); ++i) {
      builder.put(partitionList.get(i), i);
    }
    return builder.build();
  }

  /**
   * Count total files in a TIcebergContentFileStore.
   */
  public static long countContentFiles(TIcebergContentFileStore contentFiles) {
    if (contentFiles == null) return 0;

    return contentFiles.getPath_hash_to_data_file_without_deletesSize()
        + contentFiles.getPath_hash_to_data_file_with_deletesSize()
        + contentFiles.getPath_hash_to_position_delete_fileSize()
        + contentFiles.getPath_hash_to_equality_delete_fileSize();
  }

  /**
   * Merge file maps from nextContentFiles into baseContentFiles.
   */
  public static void mergeContentFiles(
      TIcebergContentFileStore baseContentFiles,
      TIcebergContentFileStore nextContentFiles) {
    if (nextContentFiles.isSetPath_hash_to_data_file_without_deletes()) {
      if (!baseContentFiles.isSetPath_hash_to_data_file_without_deletes()) {
        baseContentFiles.setPath_hash_to_data_file_without_deletes(new HashMap<>());
      }
      baseContentFiles.path_hash_to_data_file_without_deletes.putAll(
          nextContentFiles.path_hash_to_data_file_without_deletes);
    }

    if (nextContentFiles.isSetPath_hash_to_data_file_with_deletes()) {
      if (!baseContentFiles.isSetPath_hash_to_data_file_with_deletes()) {
        baseContentFiles.setPath_hash_to_data_file_with_deletes(new HashMap<>());
      }
      baseContentFiles.path_hash_to_data_file_with_deletes.putAll(
          nextContentFiles.path_hash_to_data_file_with_deletes);
    }

    if (nextContentFiles.isSetPath_hash_to_position_delete_file()) {
      if (!baseContentFiles.isSetPath_hash_to_position_delete_file()) {
        baseContentFiles.setPath_hash_to_position_delete_file(new HashMap<>());
      }
      baseContentFiles.path_hash_to_position_delete_file.putAll(
          nextContentFiles.path_hash_to_position_delete_file);
    }

    if (nextContentFiles.isSetPath_hash_to_equality_delete_file()) {
      if (!baseContentFiles.isSetPath_hash_to_equality_delete_file()) {
        baseContentFiles.setPath_hash_to_equality_delete_file(new HashMap<>());
      }
      baseContentFiles.path_hash_to_equality_delete_file.putAll(
          nextContentFiles.path_hash_to_equality_delete_file);
    }

    if (nextContentFiles.isSetData_path_hash_to_dv()) {
      if (!baseContentFiles.isSetData_path_hash_to_dv()) {
        baseContentFiles.setData_path_hash_to_dv(new HashMap<>());
      }
      baseContentFiles.data_path_hash_to_dv.putAll(
          nextContentFiles.data_path_hash_to_dv);
    }
  }
}
