rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in_part1.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29
2,"a,b",-3.5,false,1970-01-01
3,"quote""here",0.0,true,2026-06-15
CSV

cat >"$E2E_CASE_OUT/in_part2.csv" <<'CSV'
4,"",42.75,false,2038-01-19
5,<null>,<null>,<null>,<null>
6,"  padded  ",99.5,true,2025-01-02
CSV

prep_src="${E2E_CASE_WORK}/S3PrepareBucket.java"
cat >"$prep_src" <<'JAVA'
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.net.URI;

public class S3PrepareBucket
{
    public static void main(String[] args)
    {
        String endpoint = args[0];
        String region = args[1];
        String accessId = args[2];
        String accessKey = args[3];
        String bucket = args[4];

        try (S3Client s3 = S3Client.builder()
                .endpointOverride(URI.create(endpoint))
                .region(Region.of(region))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(accessId, accessKey)))
                .forcePathStyle(true)
                .build()) {
            try {
                s3.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
            }
            catch (S3Exception e) {
                if (e.statusCode() == 404) {
                    s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
                }
                else {
                    throw e;
                }
            }
            for (ListObjectsV2Response page : s3.listObjectsV2Paginator(
                    ListObjectsV2Request.builder().bucket(bucket).prefix("data/").build())) {
                for (S3Object obj : page.contents()) {
                    s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(obj.key()).build());
                }
            }
        }
    }
}
JAVA

java --class-path "${ADDAX_HOME}/plugin/writer/s3writer/libs/*" \
    "$prep_src" \
    "http://${S3_HOST}:${S3_PORT}" \
    "$S3_REGION" \
    "$S3_ACCESS_ID" \
    "$S3_ACCESS_KEY" \
    "$S3_BUCKET"
